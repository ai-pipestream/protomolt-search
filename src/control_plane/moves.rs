//! Shards that move: the target of a copy becomes the primary in the place of
//! one that is there and takes writes until then.

use tonic::Status;

use crate::pb::PlacementActionKind;

use super::state::{
    replica_key, StoredAction, StoredNodeState, StoredReplica, StoredRole, StoredState,
};
use super::DurableControlPlane;

/// Why a shard moves away from a node that is to keep its others.
pub(super) const REBALANCE: &str = "capacity rebalance";

impl DurableControlPlane {
    /// Whether the target of `action` takes the shard over from a primary whose
    /// node is there. It can be building an index and not be ready, but it has
    /// opened the shard, so it can still close it.
    pub(super) fn is_move(state: &StoredState, action: &StoredAction) -> bool {
        let source = replica_key(&action.shard_id, &action.source_node_id);
        let source = state.replicas.get(&source);
        let is_open_primary =
            source.is_some_and(|copy| copy.closed.is_empty() && copy.role == StoredRole::Primary);
        let node = state.nodes.get(&action.source_node_id);
        let is_to_leave = node.is_some_and(|node| match node.state {
            StoredNodeState::Active => action.reason == REBALANCE,
            StoredNodeState::Draining => true,
            StoredNodeState::Expired => false,
        });
        action.kind == PlacementActionKind::CopyReplica as i32 && is_open_primary && is_to_leave
    }

    /// Whether the shard moves to `node_id`. Until that is completed, the
    /// primary can take writes that the copy there lacks.
    pub(super) fn moves_to(state: &StoredState, shard_id: &str, node_id: &str) -> bool {
        state.actions.iter().any(|action| {
            action.shard_id == shard_id
                && action.target_node_id == node_id
                && Self::is_move(state, action)
        })
    }

    /// Fail for a move while its source can take another write. What the source
    /// reported before its node registered last does not count: the node can
    /// have come back with other files.
    pub(super) fn check_can_take_over(
        state: &StoredState,
        action: &StoredAction,
        source: &StoredReplica,
    ) -> Result<(), Status> {
        if !Self::is_move(state, action) || source.takes_no_writes && source.confirmed {
            return Ok(());
        }
        Err(Status::failed_precondition(format!(
            "node {:?} still takes writes for shard {:?}, so node {:?} does not take it over yet",
            source.node_id, source.shard_id, action.target_node_id
        )))
    }
}
