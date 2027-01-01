//! Clusters whose nodes leave, come back and are lost at random while their
//! shards are split, copied and removed. Whatever happens, no removal that the
//! plane lists takes the last copy of a row that is on a disk, and once the
//! nodes are back, searches go to a copy that is there.
//!
//! The plane learns of a lost node when its lease ends, and nothing can protect
//! the rows before that. So here the lease of a lost node ends before anybody
//! does anything else.
//!
//! The nodes do what `NodeAgent` does: they work through the actions of one
//! plan before they ask for the next, see right before each whether the plane
//! still has it, and refuse to remove a primary, or a copy while the plane
//! counts on another one of theirs with some of its rows that is not ready. A
//! copy that is closed or in their configuration they neither remove nor
//! replace. A shard that is to move takes writes until the copy on the other
//! node has caught up, and that copy has each of them, although nodes go by
//! plans that others have overtaken, and clients by routes that were published
//! long ago. What a node says to the plane can be lost, late or come twice.
//! Every cluster has a seed of its own, so a failure names one that shows it
//! again.

use std::collections::{BTreeMap, BTreeSet};

use super::*;
use crate::pb::{ClusterNode, ClusterNodeState, ClusterPlan, PlacementAction};

mod closed;
mod disk;
mod grants;
mod late;
mod moves;
mod nightly;
mod refused;
mod routes;
mod tally;
mod work;

use self::tally::Tally;

/// At least so many, and more until each way that a copy goes came up.
const CLUSTERS: u64 = 300;
const MOST_CLUSTERS: u64 = 3_000;
const EVENTS: usize = 250;
/// Rounds of work in which a cluster comes to rest.
const SETTLED: usize = 60;
/// A node can stop before it has said that a copy is done, but not so often.
const MOST_TIMES: usize = 20;
const SPLIT_ROWS: u64 = 100;
/// More splits than this make a cluster slow and show nothing new.
const SPLITS: u64 = 6;
const NODES: usize = 4;
/// Longer than a lease.
const LONG: u64 = 11_000;
/// How often a node that reaches the plane renews its lease.
const RENEWED: u64 = 3_000;

/// Whole numbers in a fixed order (splitmix64).
struct Dice(u64);

impl Dice {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((mixed ^ (mixed >> 31)) % bound as u64) as usize
    }

    fn one_in(&mut self, bound: usize) -> bool {
        self.below(bound) == 0
    }
}

/// Whom a node reaches.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Reach {
    Everyone,
    /// The other nodes, which can still copy from it, but not the plane.
    Nodes,
    Nobody,
}

struct Node {
    /// The last lease that it has the answer of, and when it asked for that.
    lease: NodeLease,
    asked: u64,
    /// How often the plane has taken it for lost before.
    losses: usize,
    reach: Reach,
    /// The copies on its disk, by shard. One that is broken is not ready.
    disk: BTreeMap<String, ShardReplicaState>,
    /// The copies that it has removed, until the plane knows.
    removed: BTreeSet<String>,
    /// It has another disk, and nobody has said yet that the copies are lost.
    has_lost_its_disk: bool,
    /// The plan that it asked for last and has not begun to go by.
    seen: Option<ClusterPlan>,
    /// What it has left to do of the plan before.
    round: Vec<PlacementAction>,
    /// What it has done and not told the plane yet.
    done: Option<(PlacementAction, Vec<ShardReplicaState>)>,
    writes: BTreeMap<String, moves::Writes>,
}

struct Cluster {
    plane: DurableControlPlane,
    /// The nodes that are not lost.
    nodes: Vec<Node>,
    now: u64,
    named: usize,
    /// The writes that each node had last of each shard, also of what is lost.
    had: refused::Had,
    split_sources: BTreeSet<String>,
    /// How often each node copied each shard since they were left in peace.
    copied: BTreeMap<(String, String), usize>,
    /// The nodes and shards that a route has led to.
    led_to: BTreeSet<(String, String)>,
    closed_primaries: BTreeSet<closed::ClosedPrimary>,
    /// Which node had the primary copy of each shard at the last look.
    led_by: BTreeMap<String, String>,
    /// Which node took over which shard from which one.
    moved: BTreeMap<(String, String), String>,
    wire: late::Wire,
    tally: Tally,
    told: String,
    /// How often a check at the end let a shard wait because a copy stands past the
    /// record at which the lost primary took its log in.
    waited_past_the_takeover: std::cell::Cell<u64>,
    /// How often a check at the end let a shard wait because a ready copy took the
    /// shard over and wrote nothing since, and the plane kept no proof of what it held
    /// then: its report came while the plane did not count the copy's place as
    /// confirmed, or it was no clean follower.
    waited_for_an_unproven_takeover: std::cell::Cell<u64>,
}

fn cluster_of(seed: u64, dice: &mut Dice) -> Cluster {
    let policy = ControlPolicy {
        replication_factor: 1 + dice.below(3),
        split_rows: SPLIT_ROWS,
        compact_segments: u32::MAX,
        compact_tombstone_ppm: u32::MAX,
        ..Default::default()
    };
    let mut cluster = Cluster {
        told: format!("seed {seed}, {} copies:", policy.replication_factor),
        plane: DurableControlPlane::in_memory(policy),
        nodes: Vec::new(),
        now: 1_000,
        named: 0,
        had: Default::default(),
        split_sources: BTreeSet::new(),
        copied: BTreeMap::new(),
        led_to: BTreeSet::new(),
        closed_primaries: BTreeSet::new(),
        led_by: BTreeMap::new(),
        moved: BTreeMap::new(),
        wire: late::Wire::new(!seed),
        tally: Tally::default(),
        waited_past_the_takeover: std::cell::Cell::new(0),
        waited_for_an_unproven_takeover: std::cell::Cell::new(0),
    };
    for _ in 0..2 + dice.below(3) {
        cluster.join();
    }
    let root = ShardReplicaState {
        addr: work::addr("n1", "root"),
        slot_limit: Some(1 << 20),
        configured: dice.one_in(3),
        ..replica_state("root", ShardReplicaRole::Primary, 60, 1, 0..=u64::MAX)
    };
    cluster.nodes[0].disk.insert("root".into(), root);
    cluster.report(0);
    cluster.pass(1);
    cluster
}

impl Cluster {
    /// A name that nothing had before.
    fn name(&mut self, kind: &str) -> String {
        self.named += 1;
        format!("{kind}{}", self.named)
    }

    fn tell(&mut self, what: String) {
        self.told.push(' ');
        self.told += &what;
    }

    fn join(&mut self) {
        let id = self.name("n");
        let lease = register(&self.plane, &id, &format!("http://{id}"), &id, self.now);
        self.tell(format!("{id} joins,"));
        self.nodes.push(Node {
            lease,
            asked: self.now,
            losses: 0,
            reach: Reach::Everyone,
            disk: BTreeMap::new(),
            removed: BTreeSet::new(),
            has_lost_its_disk: false,
            seen: None,
            round: Vec::new(),
            done: None,
            writes: BTreeMap::new(),
        });
    }

    /// Time passes. The nodes that reach the plane renew their leases before those
    /// end, and the plane goes over its record.
    fn pass(&mut self, ms: u64) {
        for _ in 0..ms / RENEWED {
            self.renew_all(RENEWED);
        }
        self.renew_all(ms % RENEWED);
    }

    fn renew_all(&mut self, after: u64) {
        self.now += after;
        for at in 0..self.nodes.len() {
            if self.nodes[at].reach == Reach::Everyone {
                self.renew(at, None);
            }
        }
        self.plane.reconcile(false, self.now).unwrap();
        self.mend_new_primaries();
        self.assert_routed();
        self.assert_one_writer();
        self.a_late_one_arrives();
    }

    fn plan(&self) -> ClusterPlan {
        self.plane.plan().unwrap()
    }

    /// One of the node's copies that are not the primary breaks.
    fn break_a_copy(&mut self, at: usize, dice: &mut Dice) {
        let node = &mut self.nodes[at];
        let mut copies = self.plane.plan().unwrap().replicas;
        let role = ShardReplicaRole::Replica as i32;
        copies.retain(|one| one.node_id == node.lease.node_id && one.role == role);
        if copies.is_empty() {
            return;
        }
        let broken = &copies[dice.below(copies.len())].shard_id;
        if let Some(held) = node.disk.get_mut(broken) {
            held.ready = false;
            let told = format!("{} of {} breaks,", broken, node.lease.node_id);
            self.tell(told);
            // Otherwise the plane hears of it with the next report.
            if dice.one_in(2) {
                self.report(at);
            }
        }
    }

    fn drain(&mut self, at: usize) {
        let lease = &self.nodes[at].lease;
        let request = DrainNodeRequest {
            collection: String::new(),
            node_id: lease.node_id.clone(),
            lease_token: lease.lease_token,
        };
        let told = format!("{} is to be emptied,", lease.node_id);
        if self.plane.drain(request, self.now).is_ok() {
            self.tell(told);
        }
    }

    fn reach(&mut self, at: usize, reach: Reach) {
        let node = &mut self.nodes[at];
        node.reach = reach;
        node.round.clear();
        node.done = None;
        let told = format!("{} reaches {reach:?},", node.lease.node_id);
        self.tell(told);
    }

    /// The node is back before the others reach the plane again. So the plane
    /// can count on a copy that the node has just removed.
    fn the_others_leave(&mut self, at: usize) {
        for other in 0..self.nodes.len() {
            if other != at {
                self.reach(other, Reach::Nodes);
            }
        }
        self.pass(LONG);
        self.reach(at, Reach::Everyone);
        self.pass(1);
    }

    /// The node is slow, and the others do what they have to while it still goes
    /// by the plan of before.
    fn the_others_go_on(&mut self, at: usize, dice: &mut Dice) {
        let others: Vec<_> = (0..self.nodes.len()).filter(|other| *other != at).collect();
        for &other in &others {
            if self.nodes[other].reach != Reach::Everyone {
                self.reach(other, Reach::Everyone);
            }
        }
        self.pass(1);
        for _ in 0..4 {
            for &other in &others {
                self.work(other, dice);
            }
        }
    }

    /// Every node that is not lost comes back, as does each that stops, and they
    /// work until there is nothing left to do.
    fn settle(&mut self, dice: &mut Dice) {
        self.copied.clear();
        self.wire.is_good = true;
        for _ in 0..SETTLED {
            for at in 0..self.nodes.len() {
                if self.nodes[at].reach != Reach::Everyone {
                    self.reach(at, Reach::Everyone);
                }
                self.give_up_what_is_lost(at);
                self.open_all(at);
            }
            self.pass(1);
            for at in 0..self.nodes.len() {
                self.work(at, dice);
                if self.nodes[at].seen.is_some() || self.nodes[at].done.is_some() {
                    self.work(at, dice);
                }
            }
        }
        let mut times = self.copied.values();
        let is_ended = times.all(|&times| times < MOST_TIMES);
        assert!(is_ended, "a copy never ends\n{}", self.told);
    }

    /// No shard has two primaries.
    fn assert_one_primary(&self) {
        let plan = self.plan();
        let is_primary = |one: &&ShardReplicaState| one.role() == ShardReplicaRole::Primary;
        let mut primaries = BTreeMap::new();
        for copy in plan.replicas.iter().filter(is_primary) {
            let other = primaries.insert(&copy.shard_id, &copy.node_id);
            assert!(
                other.is_none(),
                "{} has the primaries {other:?} and {}\n{}",
                copy.shard_id,
                copy.node_id,
                self.told
            );
        }
    }

    /// Searches go to a primary that has its rows, wherever an active node has
    /// them. A copy that is behind the primary does not have them: it takes
    /// over only when forced.
    fn assert_served(&self) {
        let plan = self.plan();
        for primary in &plan.replicas {
            if primary.role() != ShardReplicaRole::Primary || !primary.ready {
                continue;
            }
            let acknowledged = self.acknowledged(&primary.node_id, &primary.shard_id);
            let has_it = |node: &&ClusterNode| {
                let mut nodes = self.nodes.iter();
                let it = nodes.find(|one| one.lease.node_id == node.node_id);
                let held = it.and_then(|it| it.disk.get(&primary.shard_id));
                let writes = self.writes_on(&node.node_id, &primary.shard_id);
                let has_rows =
                    |held: &ShardReplicaState| held.ready && writes.is_superset(&acknowledged);
                node.state() == ClusterNodeState::Active && held.is_some_and(has_rows)
            };
            let holding = plan.nodes.iter().filter(has_it).map(|node| &node.node_id);
            let holding: Vec<_> = holding.collect();
            assert!(
                holding.is_empty()
                    || holding.contains(&&primary.node_id)
                    || self.waits_for_a_lost_writer(primary, &plan)
                    // A copy stands past where the lost primary took its log in.
                    || self.waits_past_the_takeover(primary, &plan)
                    // A copy took over, and the plane kept no proof of what it held.
                    || self.waits_for_an_unproven_takeover(&primary.shard_id),
                "{} is on {holding:?}, but the primary is {}\n{}\n{:?}\n{:?}\nZZDEBUG {:#?}",
                primary.shard_id,
                primary.node_id,
                self.told,
                plan.actions,
                plan.refused_actions,
                (self.plane.lock_state().unwrap().replicas.values())
                    .filter(|it| it.shard_id == primary.shard_id)
                    .map(|it| (
                        &it.node_id,
                        it.role,
                        &it.log_position,
                        &it.took_over,
                        it.confirmed,
                        it.is_of_an_earlier_primary
                    ))
                    .collect::<Vec<_>>()
            );
        }
    }

    fn something_happens(&mut self, dice: &mut Dice) {
        let at = dice.below(self.nodes.len());
        match dice.below(100) {
            0..=67 => {
                let Node { reach, round, .. } = &self.nodes[at];
                let before = *reach;
                let kind = round.first().map(|next| next.kind());
                // A copy can break at any time, and right before a removal it
                // matters most.
                if kind == Some(PlacementActionKind::DropReplica) && dice.one_in(10) {
                    self.break_a_copy(at, dice);
                }
                if self.nodes[at].seen.is_some() && dice.one_in(6) {
                    self.the_others_go_on(at, dice);
                }
                self.work(at, dice);
                if dice.one_in(4) {
                    self.the_new_node_is_away(at, dice);
                }
                if self.nodes[at].reach != before && dice.one_in(2) {
                    self.the_others_leave(at);
                }
            }
            68..=71 => self.grow(dice),
            72..=75 => self.write(dice),
            76..=79 if self.nodes.len() > 1 => {
                let left = [Reach::Nodes, Reach::Nobody][dice.below(2)];
                self.reach(at, left);
            }
            // Its lease can have ended, and it does not renew it at once.
            80..=85 => self.reach(at, Reach::Everyone),
            86..=87 if self.nodes.len() > 1 => {
                let lost = self.nodes.remove(at);
                self.tell(format!("{} IS LOST,", lost.lease.node_id));
                self.pass(LONG);
            }
            88 if self.nodes.len() < NODES => self.join(),
            89 => self.fill_the_disk(at),
            90 => self.break_a_copy(at, dice),
            91 => self.drain(at),
            92..=93 => self.pass(LONG),
            94 => self.start_without_the_disk(at),
            95 => self.come_back_with_another_disk(at),
            96 => self.close_a_copy(at, dice),
            97 => self.open_all(at),
            98 => self.compact(at, dice),
            _ => self.pass(1 + dice.below(3_000) as u64),
        }
    }
}

#[test]
fn no_listed_removal_takes_the_last_copy_of_a_row() {
    let mut all = Tally::default();
    for seed in 0..MOST_CLUSTERS {
        if seed >= CLUSTERS && all.is_enough() {
            return;
        }
        all.add(&play(seed));
    }
    panic!("{all:?}");
}

/// Seed 309: a node is emptied and another takes its shard over; that one and the
/// third copy are lost before the new primary takes a client write, and the former
/// primary has every row.
#[test]
fn zz_309() {
    let c = played(309);
    eprintln!(
        "ZZCOUNT 309 unproven {} past {}",
        c.waited_for_an_unproven_takeover.get(),
        c.waited_past_the_takeover.get()
    );
}

/// Seed 10986: the new primary takes no client write after its takeover and compacts.
#[test]
fn zz_10986() {
    let c = played(10986);
    eprintln!(
        "ZZCOUNT 10986 unproven {} past {}",
        c.waited_for_an_unproven_takeover.get(),
        c.waited_past_the_takeover.get()
    );
}

#[test]
fn zz_121() {
    let c = played(121);
    eprintln!(
        "ZZCOUNT 121 unproven {} past {}",
        c.waited_for_an_unproven_takeover.get(),
        c.waited_past_the_takeover.get()
    );
}

#[test]
fn zz_495() {
    let c = played(495);
    eprintln!(
        "ZZCOUNT 495 unproven {} past {}",
        c.waited_for_an_unproven_takeover.get(),
        c.waited_past_the_takeover.get()
    );
}

#[test]
fn zz_31335() {
    let c = played(31335);
    eprintln!(
        "ZZCOUNT 31335 unproven {} past {}",
        c.waited_for_an_unproven_takeover.get(),
        c.waited_past_the_takeover.get()
    );
}

/// Seed 1521: a node takes a shard over at a record before the last one of the old
/// primary, which wrote one more that no copy had. The new primary is lost, a third copy
/// has every row of it, and the old primary comes back. The plane waits: it cannot
/// tell a takeover from an image among the logs the primary took in.
#[test]
fn a_copy_past_where_the_lost_primary_took_its_log_in_holds_the_takeover_back() {
    let cluster = played(1521);
    assert!(
        cluster.waited_past_the_takeover.get() > 0,
        "{}",
        cluster.told
    );
}

/// What the cluster with this seed goes through.
fn play(seed: u64) -> Tally {
    played(seed).tally
}

/// The cluster with this seed, once it has gone through what [`play`] counts.
fn played(seed: u64) -> Cluster {
    let mut dice = Dice(seed);
    let mut cluster = cluster_of(seed, &mut dice);
    for _ in 0..EVENTS {
        cluster.something_happens(&mut dice);
        cluster.assert_one_primary();
        cluster.assert_one_writer();
        cluster.assert_closed_primaries_stay();
        cluster.assert_new_primaries_are_there();
    }
    cluster.settle(&mut dice);
    cluster.assert_refused_copies_lack_writes();
    cluster.assert_no_copy_waits_for_a_person();
    cluster.assert_served();
    cluster.assert_all_open();
    cluster.assert_writes_go_on();
    cluster.assert_emptied();
    let waited = cluster.waited_for_an_unproven_takeover.get();
    if waited > 0 {
        eprintln!(
            "seed {seed}: {waited} checks let a shard wait: a takeover the plane kept no proof of"
        );
    }
    let waited = cluster.waited_past_the_takeover.get();
    if waited > 0 {
        eprintln!("seed {seed}: {waited} checks let a shard wait: a copy past where the lost primary took its log in");
    }
    cluster
}
