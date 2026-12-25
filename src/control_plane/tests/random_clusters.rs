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
//! copy, and refuse to remove a primary. Every cluster has a seed of its own,
//! so a failure names one that shows it again.

use std::collections::{BTreeMap, BTreeSet};

use super::*;
use crate::node_agent::gone::is_missed;
use crate::pb::{ClusterNode, ClusterNodeState, ClusterPlan, PlacementAction};

const CLUSTERS: u64 = 300;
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
    /// Copies that the plane counted on and the node no longer had.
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

    /// The node says what it holds, in the roles that the plane has given it,
    /// and what it no longer has. A report can be refused: the lease has ended,
    /// or the shard was replaced.
    fn report(&mut self, at: usize) {
        let Node { lease, disk, .. } = &self.nodes[at];
        let plan = self.plan();
        let mut replicas = Vec::new();
        for held in disk.values() {
            let is_it = |one: &&ShardReplicaState| {
                one.shard_id == held.shard_id && one.node_id == lease.node_id
            };
            let role = plan.replicas.iter().find(is_it).map(|one| one.role);
            replicas.push(ShardReplicaState {
                role: role.unwrap_or(held.role),
                ..held.clone()
            });
        }
        for copy in &plan.replicas {
            if !disk.contains_key(&copy.shard_id) && is_missed(&lease.node_id, copy, &plan) {
                self.tally.missed += 1;
                replicas.push(ShardReplicaState {
                    ready: false,
                    role: ShardReplicaRole::Replica as i32,
                    ..copy.clone()
                });
            }
        }
        for replica in replicas {
            let request = ReportShardRequest {
                collection: String::new(),
                node_id: lease.node_id.clone(),
                lease_token: lease.lease_token,
                replica: Some(replica),
            };
            let _ = self.plane.report(request, self.now);
            // As the service does after each report and each completion.
            self.plane.reconcile(false, self.now).unwrap();
        }
    }

    /// The node does its next action, or asks for its next plan.
    fn work(&mut self, at: usize, dice: &mut Dice) {
        if self.nodes[at].reach != Reach::Everyone {
            return;
        }
        if self.nodes[at].round.is_empty() {
            self.report(at);
            let mut actions = self.plan().actions;
            actions.retain(|one| one.target_node_id == self.nodes[at].lease.node_id);
            self.nodes[at].round = actions;
            return;
        }
        let action = self.nodes[at].round.remove(0);
        let outputs = match PlacementActionKind::try_from(action.kind) {
            Ok(PlacementActionKind::CopyReplica) => self.copy(at, &action),
            Ok(PlacementActionKind::SplitShard) => return self.split(at, &action),
            Ok(PlacementActionKind::DropReplica) => self.remove(at, &action),
            _ => return,
        };
        // The node can stop before it has told the plane.
        if let Some(outputs) = outputs.filter(|_| !dice.one_in(8)) {
            let lease = self.nodes[at].lease.clone();
            let _ = complete(&self.plane, &lease, action.action_id, outputs, self.now);
            self.plane.reconcile(false, self.now).unwrap();
        }
    }

    fn copy(&mut self, at: usize, action: &PlacementAction) -> Option<Vec<ShardReplicaState>> {
        let primary = ShardReplicaRole::Primary as i32;
        let plan = self.plan();
        let mut records = plan.replicas.iter();
        let from = records.find(|one| one.shard_id == action.shard_id && one.role == primary)?;
        let mut others = self.nodes.iter().filter(|one| one.reach != Reach::Nobody);
        let source = others.find(|one| one.lease.node_id == from.node_id)?;
        let held = source.disk.get(&action.shard_id).filter(|one| one.ready)?;
        let copied = ShardReplicaState {
            role: ShardReplicaRole::Replica as i32,
            ..held.clone()
        };
        let node = &mut self.nodes[at];
        if from.node_id == node.lease.node_id {
            return None;
        }
        node.disk.insert(action.shard_id.clone(), copied.clone());
        let told = format!("{} copies {},", node.lease.node_id, action.shard_id);
        self.tell(told);
        self.tally.copies += 1;
        Some(vec![copied])
    }

    fn split(&mut self, at: usize, action: &PlacementAction) {
        let disk = &self.nodes[at].disk;
        let Some(held) = disk.get(&action.shard_id).filter(|one| one.ready).cloned() else {
            return;
        };
        let middle = held.hash_lo + (held.hash_hi - held.hash_lo) / 2;
        let halves = [(held.hash_lo, middle), (middle + 1, held.hash_hi)];
        let ranges = halves.into_iter().zip(&action.child_slot_ranges);
        let mut outputs = Vec::new();
        for (rows, ((lo, hi), ids)) in [50, 51].into_iter().zip(ranges) {
            let name = self.name("s");
            outputs.push(ShardReplicaState {
                slot_offset: ids.slot_offset,
                slot_limit: Some(ids.slot_limit),
                ..action_output(&name, action.target_generation, lo, hi, rows)
            });
        }
        let lease = self.nodes[at].lease.clone();
        let done = outputs.clone();
        if complete(&self.plane, &lease, action.action_id, done, self.now).is_err() {
            return;
        }
        self.plane.reconcile(false, self.now).unwrap();
        let names = [&outputs[0].shard_id, &outputs[1].shard_id];
        let told = format!("{} splits {} into {names:?},", lease.node_id, held.shard_id);
        self.tell(told);
        self.tally.splits += 1;
        let disk = &mut self.nodes[at].disk;
        disk.remove(&held.shard_id);
        disk.extend(outputs.into_iter().map(|one| (one.shard_id.clone(), one)));
        self.split_sources.insert(held.shard_id);
    }

    fn remove(&mut self, at: usize, action: &PlacementAction) -> Option<Vec<ShardReplicaState>> {
        let plan = self.plan();
        let mut listed = plan.actions.iter();
        if !listed.any(|one| one.action_id == action.action_id) {
            self.tally.not_listed_any_more += 1;
            return None;
        }
        let node_id = self.nodes[at].lease.node_id.clone();
        let is_primary = plan.replicas.iter().any(|one| {
            let is_it = one.shard_id == action.shard_id && one.node_id == node_id;
            is_it && one.role == ShardReplicaRole::Primary as i32
        });
        if is_primary {
            return None;
        }
        if let Some(removed) = self.nodes[at].disk.remove(&action.shard_id) {
            self.tell(format!("{node_id} removes {},", action.shard_id));
            assert!(
                !removed.ready || self.is_on_disk(removed.hash_lo, removed.hash_hi),
                "{node_id} has removed the last copy of {} ({})\n{}",
                action.shard_id,
                action.reason,
                self.told
            );
            match self.split_sources.contains(&action.shard_id) {
                true => self.tally.leftovers_removed += 1,
                false => self.tally.replaced_removed += 1,
            }
        }
        Some(Vec::new())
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

    /// A primary has more rows now than one shard may have.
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
            self.report(at);
        }
    }

    /// A copy is gone from the node's disk. Another active node has one, or its
    /// rows would be lost.
    fn lose_a_copy(&mut self, at: usize, dice: &mut Dice) {
        let node = &self.nodes[at];
        let node_id = node.lease.node_id.clone();
        let plan = self.plan();
        let is_elsewhere = |shard_id: &String| {
            let others = self.nodes.iter().filter(|one| one.lease.node_id != node_id);
            let mut held = others.filter_map(|one| one.disk.get(shard_id));
            held.any(|held| held.ready)
        };
        let could_go = |one: &&ShardReplicaState| {
            let is_here = node.disk.contains_key(&one.shard_id);
            is_here && is_missed(&node_id, one, &plan) && is_elsewhere(&one.shard_id)
        };
        let copies: Vec<_> = plan.replicas.iter().filter(could_go).collect();
        if copies.is_empty() || node.reach != Reach::Everyone {
            return;
        }
        let gone = &copies[dice.below(copies.len())].shard_id;
        self.nodes[at].disk.remove(gone);
        self.tell(format!("{gone} is gone from {node_id},"));
        self.report(at);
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

    /// Every node that is not lost comes back, and they work until there is
    /// nothing left to do.
    fn settle(&mut self, dice: &mut Dice) {
        for at in 0..self.nodes.len() {
            self.reach(at, Reach::Everyone);
        }
        for _ in 0..SETTLED {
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
    /// them.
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
                node.state() == ClusterNodeState::Active && held.is_some_and(|held| held.ready)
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
            0..=67 => self.work(at, dice),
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
            94 => self.lose_a_copy(at, dice),
            92..=93 => self.pass(LONG),
            _ => self.pass(1 + dice.below(3_000) as u64),
        }
    }
}

#[test]
fn no_listed_removal_takes_the_last_copy_of_a_row() {
    let mut all = Tally::default();
    for seed in 0..CLUSTERS {
        let mut dice = Dice(seed);
        let mut cluster = cluster_of(seed, &mut dice);
        for _ in 0..EVENTS {
            cluster.something_happens(&mut dice);
            cluster.assert_one_primary();
        }
        cluster.settle(&mut dice);
        cluster.assert_served();
        all.splits += cluster.tally.splits;
        all.copies += cluster.tally.copies;
        all.leftovers_removed += cluster.tally.leftovers_removed;
        all.replaced_removed += cluster.tally.replaced_removed;
        all.not_listed_any_more += cluster.tally.not_listed_any_more;
        all.missed += cluster.tally.missed;
    }
    // Each way that a copy goes, or stays after all, came up.
    let ways = [
        all.splits,
        all.copies,
        all.leftovers_removed,
        all.replaced_removed,
        all.not_listed_any_more,
        all.missed,
    ];
    assert!(ways.iter().all(|&times| times > 10), "{all:?}");
}
