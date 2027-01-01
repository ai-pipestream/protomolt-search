//! Nodes that come back with another disk.

use std::mem::take;

use super::*;

impl Cluster {
    /// The node is back with an empty disk, and has reported nothing yet.
    pub(super) fn come_back_with_another_disk(&mut self, at: usize) {
        let node = &mut self.nodes[at];
        (node.disk, node.removed) = Default::default();
        node.writes.clear();
        node.has_lost_its_disk = true;
        node.reach = Reach::Everyone;
        self.start(at);
        self.tell(format!(
            "{} has another disk,",
            self.nodes[at].lease.node_id
        ));
        self.pass(1);
    }

    /// Somebody writes down for the node which copies are gone.
    pub(super) fn give_up_what_is_lost(&mut self, at: usize) {
        let copies = self.plan().replicas;
        let node = &mut self.nodes[at];
        if !take(&mut node.has_lost_its_disk) {
            return;
        }
        for copy in copies {
            if copy.node_id == node.lease.node_id && !node.disk.contains_key(&copy.shard_id) {
                node.removed.insert(copy.shard_id);
            }
        }
    }

    /// A copy that is open and not ready builds an index, and that comes to its end by
    /// itself. The plane can make it the primary before it hears of that. A primary
    /// builds none here, so this one is ready again.
    pub(super) fn mend_new_primaries(&mut self) {
        for primary in self.plan().replicas {
            if primary.role() != ShardReplicaRole::Primary || !primary.ready {
                continue;
            }
            let mut nodes = self.nodes.iter_mut();
            let node = nodes.find(|node| node.lease.node_id == primary.node_id);
            let held = node.and_then(|node| node.disk.get_mut(&primary.shard_id));
            if let Some(held) = held.filter(|held| held.closed.is_empty()) {
                held.ready = true;
            }
        }
    }

    /// The plane makes no copy the primary by what its node has said before it came
    /// back with another disk. A node that has removed its copy since says so next.
    pub(super) fn assert_new_primaries_are_there(&mut self) {
        let mut copies = self.plan().replicas;
        copies.retain(|copy| copy.role() == ShardReplicaRole::Primary);
        let ids = |copy: ShardReplicaState| (copy.shard_id, copy.node_id);
        let now: BTreeMap<_, _> = copies.into_iter().map(ids).collect();
        for (shard_id, node_id) in &now {
            let is_new = self.led_by.get(shard_id).is_some_and(|it| it != node_id);
            let is_gone = |node: &Node| {
                node.lease.node_id == *node_id
                    && node.has_lost_its_disk
                    && !node.disk.contains_key(shard_id)
                    && !node.removed.contains(shard_id)
            };
            assert!(
                !(is_new && self.nodes.iter().any(is_gone)),
                "{node_id} leads {shard_id}, which it lost with its disk\n{}",
                self.told
            );
        }
        self.assert_promoted_with_all(&now);
        self.led_by = now;
    }

    /// Whether the nodes that are not lost have every row of this range, maybe
    /// each in another shard.
    pub(super) fn is_on_disk(&self, lo: u64, hi: u64) -> bool {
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
}
