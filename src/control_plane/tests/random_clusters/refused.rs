//! Copies that do not take over.

use super::*;

/// The writes of each copy, by its node and its shard.
#[derive(Default)]
pub(super) struct Had(BTreeMap<(String, String), BTreeSet<usize>>);

impl Had {
    pub(super) fn note(&mut self, node_id: &str, shard_id: &str, writes: &[usize]) {
        let key = (node_id.to_string(), shard_id.to_string());
        self.0.insert(key, writes.iter().copied().collect());
    }

    fn of(&self, copy: &ShardReplicaState) -> BTreeSet<usize> {
        self.by_node(&copy.node_id, &copy.shard_id)
    }

    /// The last writes noted of the copy of `shard_id` on `node_id`.
    pub(super) fn by_node(&self, node_id: &str, shard_id: &str) -> BTreeSet<usize> {
        let key = (node_id.to_string(), shard_id.to_string());
        self.0.get(&key).cloned().unwrap_or_default()
    }
}

impl Cluster {
    /// A shard waits for someone to choose a copy only while each copy that is
    /// there lacks a write that the primary had, or could have taken without a lease.
    pub(super) fn assert_refused_copies_lack_writes(&self) {
        let plan = self.plan();
        let is_active = |copy: &&ShardReplicaState| {
            let mut nodes = plan.nodes.iter();
            let node = nodes.find(|node| node.node_id == copy.node_id);
            node.is_some_and(|node| node.state() == ClusterNodeState::Active)
        };
        for refused in &plan.refused_actions {
            if refused.kind() != PlacementActionKind::PromoteReplica {
                continue;
            }
            let copies = plan.replicas.iter();
            let (primaries, copies): (Vec<_>, Vec<_>) = copies
                .filter(|copy| copy.shard_id == refused.shard_id)
                .partition(|copy| copy.role() == ShardReplicaRole::Primary);
            if self.waits_for_a_lost_writer(primaries[0], &plan) {
                continue;
            }
            for copy in copies
                .into_iter()
                .filter(|copy| copy.ready)
                .filter(is_active)
            {
                assert!(
                    !self.had.of(primaries[0]).is_subset(&self.had.of(copy)),
                    "the copy of {} on {} has every write: {}\n{}",
                    copy.shard_id,
                    copy.node_id,
                    refused.reason,
                    self.told
                );
            }
        }
    }
}
