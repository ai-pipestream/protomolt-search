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
//! plan before they ask for the next, ask again right before they remove a
//! copy, and refuse to remove a primary, or a copy while the plane counts on
//! another one of theirs with some of its rows that is not ready. Every cluster
//! has a seed of its own, so a failure names one that shows it again.

use std::collections::{BTreeMap, BTreeSet};
use std::mem::take;

use super::*;
use crate::pb::{ClusterNode, ClusterNodeState, ClusterPlan, PlacementAction};

mod disk;
mod work;

/// At least so many, and more until each way that a copy goes came up.
const CLUSTERS: u64 = 300;
const MOST_CLUSTERS: u64 = 3_000;
const EVENTS: usize = 250;
/// Rounds of work in which a cluster comes to rest.
const SETTLED: usize = 60;
const SPLIT_ROWS: u64 = 100;
/// More splits than this make a cluster slow and show nothing new.
const SPLITS: u64 = 6;
const NODES: usize = 4;
/// Longer than a lease.
const LONG: u64 = 11_000;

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
    lease: NodeLease,
    reach: Reach,
    /// The copies on its disk, by shard. One that is broken is not ready.
    disk: BTreeMap<String, ShardReplicaState>,
    /// The copies that it has removed, until the plane knows.
    removed: BTreeSet<String>,
    /// It has another disk, and nobody has said yet that the copies are lost.
    has_lost_its_disk: bool,
    /// What it has left to do of the plan it asked for last.
    round: Vec<PlacementAction>,
}

/// What the clusters went through, to see that they went through enough.
#[derive(Default, Debug)]
struct Tally {
    splits: u64,
    copies: u64,
    leftovers_removed: u64,
    replaced_removed: u64,
    /// Removals of a plan that the plane no longer listed when the node asked
    /// again.
    not_listed_any_more: u64,
    /// Removals that waited because the plane counted on another copy of the
    /// node that was not ready.
    not_ready_after_all: u64,
    /// Copies that the plane counted on and the node had removed.
    missed: u64,
}

struct Cluster {
    plane: DurableControlPlane,
    /// The nodes that are not lost.
    nodes: Vec<Node>,
    now: u64,
    named: usize,
    split_sources: BTreeSet<String>,
    tally: Tally,
    told: String,
}

fn cluster_of(seed: u64, dice: &mut Dice) -> Cluster {
    let policy = ControlPolicy {
        replication_factor: 1 + dice.below(3),
        split_rows: SPLIT_ROWS,
        compact_segments: u32::MAX,
        ..Default::default()
    };
    let mut cluster = Cluster {
        told: format!("seed {seed}, {} copies:", policy.replication_factor),
        plane: DurableControlPlane::in_memory(policy),
        nodes: Vec::new(),
        now: 1_000,
        named: 0,
        split_sources: BTreeSet::new(),
        tally: Tally::default(),
    };
    for _ in 0..2 + dice.below(3) {
        cluster.join();
    }
    let root = ShardReplicaState {
        slot_limit: Some(1 << 20),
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
            reach: Reach::Everyone,
            disk: BTreeMap::new(),
            removed: BTreeSet::new(),
            has_lost_its_disk: false,
            round: Vec::new(),
        });
    }

    /// Time passes. The nodes that reach the plane renew their leases, and the
    /// plane goes over its record.
    fn pass(&mut self, ms: u64) {
        self.now += ms;
        for node in &mut self.nodes {
            if node.reach == Reach::Everyone {
                let id = node.lease.node_id.clone();
                let request = RenewNodeLeaseRequest {
                    node_id: id.clone(),
                    lease_token: node.lease.lease_token,
                    lease_ms: 10_000,
                    ..Default::default()
                };
                let renewed = self.plane.renew(request, self.now);
                let again = |_| register(&self.plane, &id, &format!("http://{id}"), &id, self.now);
                node.lease = renewed.unwrap_or_else(again);
            }
        }
        self.plane.reconcile(false, self.now).unwrap();
    }

    fn plan(&self) -> ClusterPlan {
        self.plane.plan().unwrap()
    }

    /// Whether the nodes that are not lost have every row of this range, maybe
    /// each in another shard.
    fn is_on_disk(&self, lo: u64, hi: u64) -> bool {
        let copies = self.nodes.iter().flat_map(|node| node.disk.values());
        let whole: Vec<_> = copies.filter(|one| one.ready).collect();
        let mut next = lo;
        loop {
            let of_next = |one: &&&ShardReplicaState| (one.hash_lo..=one.hash_hi).contains(&next);
            let furthest = whole.iter().filter(of_next).map(|one| one.hash_hi).max();
            match furthest {
                None => return false,
                Some(end) if end >= hi => return true,
                Some(end) => next = end + 1,
            }
        }
    }

    /// A primary has more rows now than one shard may have, written through
    /// its log, so a copy taken before is behind it.
    fn grow(&mut self, dice: &mut Dice) {
        let primary = ShardReplicaRole::Primary as i32;
        let mut primaries = self.plan().replicas;
        primaries.retain(|one| one.role == primary);
        if self.tally.splits >= SPLITS || primaries.is_empty() {
            return;
        }
        let grown = &primaries[dice.below(primaries.len())];
        let mut nodes = self.nodes.iter_mut();
        let node = nodes.find(|one| one.lease.node_id == grown.node_id);
        if let Some(held) = node.and_then(|one| one.disk.get_mut(&grown.shard_id)) {
            held.rows = SPLIT_ROWS + 1;
            if let Some(position) = held.log_position.as_mut() {
                position.clock += SPLIT_ROWS + 1;
            }
        }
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

    /// The node starts while its disk is not mounted, and once more when it is.
    /// The plane goes on to count on its copies.
    fn start_without_the_disk(&mut self, at: usize) {
        let node = &mut self.nodes[at];
        let (disk, removed) = (take(&mut node.disk), take(&mut node.removed));
        let recorded = self.plan().replicas;
        self.report(at);
        assert_eq!(self.plan().replicas, recorded, "{}", self.told);
        let node = &mut self.nodes[at];
        (node.disk, node.removed) = (disk, removed);
        node.round.clear();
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

    /// Every node that is not lost comes back, as does each that stops, and they
    /// work until there is nothing left to do.
    fn settle(&mut self, dice: &mut Dice) {
        for _ in 0..SETTLED {
            for at in 0..self.nodes.len() {
                if self.nodes[at].reach != Reach::Everyone {
                    self.reach(at, Reach::Everyone);
                }
                self.give_up_what_is_lost(at);
            }
            self.pass(1);
            for at in 0..self.nodes.len() {
                self.work(at, dice);
            }
        }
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
            let has_it = |node: &&ClusterNode| {
                let mut nodes = self.nodes.iter();
                let it = nodes.find(|one| one.lease.node_id == node.node_id);
                let held = it.and_then(|it| it.disk.get(&primary.shard_id));
                let has_rows = |held: &ShardReplicaState| held.ready && held.rows >= primary.rows;
                node.state() == ClusterNodeState::Active && held.is_some_and(has_rows)
            };
            let holding = plan.nodes.iter().filter(has_it).map(|node| &node.node_id);
            let holding: Vec<_> = holding.collect();
            assert!(
                holding.is_empty() || holding.contains(&&primary.node_id),
                "{} is on {holding:?}, but the primary is {}\n{}",
                primary.shard_id,
                primary.node_id,
                self.told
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
                self.work(at, dice);
                if self.nodes[at].reach != before && dice.one_in(2) {
                    self.the_others_leave(at);
                }
            }
            68..=75 => self.grow(dice),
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
            88..=89 if self.nodes.len() < NODES => self.join(),
            90 => self.break_a_copy(at, dice),
            91 => self.drain(at),
            92..=93 => self.pass(LONG),
            94 => self.start_without_the_disk(at),
            95 => self.come_back_with_another_disk(at),
            _ => self.pass(1 + dice.below(3_000) as u64),
        }
    }
}

impl Tally {
    fn add(&mut self, one: &Tally) {
        self.splits += one.splits;
        self.copies += one.copies;
        self.leftovers_removed += one.leftovers_removed;
        self.replaced_removed += one.replaced_removed;
        self.not_listed_any_more += one.not_listed_any_more;
        self.not_ready_after_all += one.not_ready_after_all;
        self.missed += one.missed;
    }

    /// Whether each way that a copy goes, or stays after all, came up.
    fn is_enough(&self) -> bool {
        let ways = [
            self.splits,
            self.copies,
            self.leftovers_removed,
            self.replaced_removed,
            self.not_listed_any_more,
            self.not_ready_after_all,
            self.missed,
        ];
        ways.iter().all(|&times| times > 10)
    }
}

#[test]
fn no_listed_removal_takes_the_last_copy_of_a_row() {
    let mut all = Tally::default();
    for seed in 0..MOST_CLUSTERS {
        if seed >= CLUSTERS && all.is_enough() {
            return;
        }
        let mut dice = Dice(seed);
        let mut cluster = cluster_of(seed, &mut dice);
        for _ in 0..EVENTS {
            cluster.something_happens(&mut dice);
            cluster.assert_one_primary();
        }
        cluster.settle(&mut dice);
        cluster.assert_served();
        all.add(&cluster.tally);
    }
    panic!("{all:?}");
}
