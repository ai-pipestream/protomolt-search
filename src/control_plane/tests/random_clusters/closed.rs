//! Copies that their node has and cannot open, for a while. Its other copies
//! stay open.

use std::mem::take;

use super::*;
use crate::node_agent::gone::{is_being_removed, is_missed};

const DAMAGED: &str = "its files did not open";
const REMOVED: &str = "it was removed here";
const MISSING: &str = "its files are not here";

/// A closed primary that the plane knows of.
#[derive(PartialEq, Eq, PartialOrd, Ord, Debug)]
pub(super) struct ClosedPrimary {
    node_id: String,
    /// The node gets another one when the plane has taken it for lost.
    lease_token: u64,
    shard_id: String,
}

fn is_primary(copy: &ShardReplicaState) -> bool {
    copy.role() == ShardReplicaRole::Primary
}

impl Node {
    /// The node starts again.
    pub(super) fn forget(&mut self) {
        self.round.clear();
        (self.seen, self.done) = (None, None);
    }

    pub(super) fn is_closed(&self, shard_id: &str) -> bool {
        let held = self.disk.get(shard_id);
        held.is_some_and(|held| !held.closed.is_empty())
    }

    /// Its configuration names the shard, so it neither replaces nor removes that.
    pub(super) fn is_configured(&self, shard_id: &str) -> bool {
        let held = self.disk.get(shard_id);
        held.is_some_and(|held| held.configured)
    }

    /// The reports of the copies in `plan` that this node does not serve and has
    /// not removed.
    pub(super) fn closed(&self, plan: &ClusterPlan) -> Vec<ShardReplicaState> {
        let of_it = |copy: &&ShardReplicaState| copy.node_id == self.lease.node_id;
        let copies = plan.replicas.iter().filter(of_it);
        let closed = copies.filter_map(|copy| {
            let closed = match self.disk.get(&copy.shard_id) {
                Some(held) if held.closed.is_empty() => return None,
                Some(held) => held.closed.clone(),
                // The plane does not count on it.
                None if !copy.ready && copy.closed.is_empty() => return None,
                None if !self.removed.contains(&copy.shard_id) => MISSING.into(),
                None if is_being_removed(copy, plan)
                    || is_missed(&self.lease.node_id, copy, plan) =>
                {
                    return None
                }
                None => REMOVED.into(),
            };
            Some(ShardReplicaState {
                ready: false,
                closed,
                removed: false,
                ..copy.clone()
            })
        });
        closed.collect()
    }
}

impl Cluster {
    /// The node starts again, and one of its copies does not open.
    pub(super) fn close_a_copy(&mut self, at: usize, dice: &mut Dice) {
        let node = &mut self.nodes[at];
        let mut open: Vec<_> = node.disk.values_mut().filter(|it| it.ready).collect();
        if open.is_empty() {
            return;
        }
        let nth = dice.below(open.len());
        let held = &mut open[nth];
        (held.ready, held.closed) = (false, DAMAGED.into());
        let told = format!("{} of {} is closed,", held.shard_id, node.lease.node_id);
        node.forget();
        self.tell(told);
        self.report(at);
        self.tally.closed += 1;
    }

    /// The node starts again, and all its copies open.
    pub(super) fn open_all(&mut self, at: usize) {
        let node = &mut self.nodes[at];
        let closed = node.disk.values_mut().filter(|it| !it.closed.is_empty());
        let mut opened = Vec::new();
        for held in closed {
            (held.ready, held.closed) = (true, String::new());
            opened.push(held.shard_id.clone());
        }
        if !opened.is_empty() {
            node.forget();
            let told = format!("{} opens {opened:?},", node.lease.node_id);
            self.tell(told);
        }
    }

    /// The node starts while its disk is not mounted, and once more when it is.
    pub(super) fn start_without_the_disk(&mut self, at: usize) {
        let node = &mut self.nodes[at];
        let (disk, removed) = (take(&mut node.disk), take(&mut node.removed));
        self.report(at);
        self.assert_closed_primaries_stay();
        let node = &mut self.nodes[at];
        (node.disk, node.removed) = (disk, removed);
        node.forget();
    }

    /// Another copy can lack writes that a closed primary has. So it stays the
    /// primary from when the plane hears of it until it opens or its node is
    /// lost.
    pub(super) fn assert_closed_primaries_stay(&mut self) {
        let plan = self.plan();
        let mut closed = BTreeSet::new();
        for node in &self.nodes {
            for copy in node.closed(&plan) {
                closed.insert(ClosedPrimary {
                    node_id: node.lease.node_id.clone(),
                    lease_token: node.lease.lease_token,
                    shard_id: copy.shard_id,
                });
            }
        }
        let on_record = |it: &ClosedPrimary| {
            let mut copies = plan.replicas.iter();
            copies.find(|copy| copy.shard_id == it.shard_id && copy.node_id == it.node_id)
        };
        let is_lost = |it: &ClosedPrimary| {
            let mut nodes = plan.nodes.iter();
            let node = nodes.find(|node| node.node_id == it.node_id);
            node.is_none_or(|node| node.state() == ClusterNodeState::Expired)
        };
        for it in self.closed_primaries.intersection(&closed) {
            assert!(
                is_lost(it) || on_record(it).is_some_and(is_primary),
                "{it:?} was closed and is no longer the primary\n{}",
                self.told
            );
        }
        let is_known = |it: &ClosedPrimary| {
            let copy = on_record(it).filter(|copy| is_primary(copy));
            copy.is_some_and(|copy| !copy.closed.is_empty())
        };
        closed.retain(|it| is_known(it) && !is_lost(it));
        self.closed_primaries = closed;
    }

    /// The shard has moved away from the node, and the new primary has every write
    /// that was there. So it does not matter that the old copy does not open.
    pub(super) fn is_not_missed(&mut self, node_id: &str, shard_id: &str) {
        let copies = &mut self.closed_primaries;
        copies.retain(|it| it.node_id != node_id || it.shard_id != shard_id);
    }

    /// The plane has heard of each copy that is open again. It hears nothing
    /// more from a node that is lost, and a node cannot bring back what it has
    /// removed.
    pub(super) fn assert_all_open(&self) {
        let is_here = |copy: &ShardReplicaState| {
            let mut nodes = self.nodes.iter();
            nodes.any(|node| node.lease.node_id == copy.node_id)
        };
        let mut closed = self.plan().replicas;
        closed.retain(|copy| !["", REMOVED].contains(&&*copy.closed) && is_here(copy));
        assert!(closed.is_empty(), "{closed:?}\n{}", self.told);
    }
}
