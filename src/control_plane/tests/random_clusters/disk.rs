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
        node.round.clear();
        node.reach = Reach::Everyone;
        let id = node.lease.node_id.clone();
        node.lease = register(&self.plane, &id, &format!("http://{id}"), &id, self.now);
        self.tell(format!("{id} has another disk,"));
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
}
