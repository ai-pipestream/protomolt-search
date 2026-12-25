//! Copies that the plane counts on and this node no longer has.

use crate::pb::{
    ClusterNodeState, ClusterPlan, PlacementActionKind, ShardReplicaRole, ShardReplicaState,
};

use super::NodeAgent;

impl NodeAgent {
    /// Report each copy that `plan` has as a ready one of this node, and that
    /// is not on its disk, as not ready, so that another copy takes its place.
    /// The plane can count on a copy again while its node removes it, and a
    /// node can come back with an empty disk. The answer names each report
    /// that failed.
    ///
    /// A copy that is on the disk and not served is not gone: it, or another
    /// one before it, could not be opened. It can have writes that no other
    /// copy has yet, and the plane would have it replaced by one without them.
    ///
    /// `served` is what the node served before it read `plan`: it serves a
    /// copy before the plane has it as ready, and stops only after the plane
    /// listed its removal or took the split of it.
    pub(super) async fn report_gone(&self, served: &[String], plan: &ClusterPlan) -> Vec<String> {
        let node_id = &self.inner.config.node_id;
        let mut failed = Vec::new();
        for copy in plan.replicas.iter().filter(|it| &it.node_id == node_id) {
            let is_served =
                served.contains(&copy.shard_id) || self.served(&copy.shard_id).is_some();
            if is_served || self.is_on_disk(&copy.shard_id) || !is_missed(node_id, copy, plan) {
                continue;
            }
            eprintln!(
                "node {:?}: shard {:?} is not here, but the plane has a ready copy of this \
                 node at {}; reporting it as not ready",
                node_id, copy.shard_id, copy.addr
            );
            let gone = ShardReplicaState {
                ready: false,
                // The plane can have made another copy the primary since.
                role: ShardReplicaRole::Replica as i32,
                ..copy.clone()
            };
            if let Err(error) = self.send_report(gone).await {
                failed.push(error);
            }
        }
        failed
    }

    /// Whether the node has files of a copy it placed, or can't tell.
    fn is_on_disk(&self, shard_id: &str) -> bool {
        let dir = self.shard_dir(shard_id);
        dir.map_or(true, |dir| dir.try_exists().unwrap_or(true))
    }
}

/// Whether `copy`, which node `node_id` does not serve, is one that the plane
/// takes for a ready copy there, and another node can take over from. If none
/// can, a report would only hide that the shard's rows are missing. The end of
/// a removal that is still listed tells the plane of it.
pub(crate) fn is_missed(node_id: &str, copy: &ShardReplicaState, plan: &ClusterPlan) -> bool {
    let is_active = |id: &str| {
        let mut nodes = plan.nodes.iter();
        nodes.any(|node| node.node_id == id && node.state() == ClusterNodeState::Active)
    };
    let can_take_over = |other: &ShardReplicaState| {
        other.shard_id == copy.shard_id
            && other.node_id != copy.node_id
            && other.ready
            && is_active(&other.node_id)
    };
    let is_being_removed = plan.actions.iter().any(|action| {
        action.kind() == PlacementActionKind::DropReplica
            && action.shard_id == copy.shard_id
            && action.target_node_id == node_id
    });
    copy.node_id == node_id
        && copy.ready
        && !is_being_removed
        && plan.replicas.iter().any(can_take_over)
}
