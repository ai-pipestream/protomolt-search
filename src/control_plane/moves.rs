//! Shards that move: the target of a copy becomes the primary, and the copy on
//! the source goes.
//!
//! The source closes for the action that this is, by its number, and says so
//! ([`StoredReplica::closed_for`]). Its last report decides. The action is
//! completed only with that of a source which is closed for it, and the plane
//! takes one of a source that is open again only from a primary, and gives the
//! action another number with it. So no row comes to the old copy after the
//! target has gone by what is in it, in whatever order the reports come.

use tonic::Status;

use crate::pb::{PlacementActionKind, ShardReplicaRole, ShardReplicaState};

use super::state::{
    replica_key, StoredAction, StoredNodeState, StoredReplica, StoredRole, StoredState,
};
use super::DurableControlPlane;

/// Why a shard moves away from a node that is to keep its others.
pub(super) const REBALANCE: &str = "capacity rebalance";

impl DurableControlPlane {
    /// The copy of `action`'s source, if it goes when the action is completed: its
    /// node is to be emptied, has too little disk left, or is lost.
    fn handed_over<'a>(state: &'a StoredState, action: &StoredAction) -> Option<&'a StoredReplica> {
        let node = state.nodes.get(&action.source_node_id);
        let stays = node.is_some_and(|node| node.state == StoredNodeState::Active)
            && action.reason != REBALANCE;
        if action.kind != PlacementActionKind::CopyReplica as i32 || stays {
            return None;
        }
        let source = replica_key(&action.shard_id, &action.source_node_id);
        state.replicas.get(&source)
    }

    pub(super) fn hands_over(state: &StoredState, action: &StoredAction) -> bool {
        Self::handed_over(state, action).is_some()
    }

    /// Whether the shard moves to `node_id` from a primary whose node is there.
    /// That one can be building an index and not be ready, but it has opened the
    /// shard. Until the move is completed, it can take writes that the copy on
    /// `node_id` lacks.
    pub(super) fn moves_to(state: &StoredState, shard_id: &str, node_id: &str) -> bool {
        let is_open_primary = |copy: &StoredReplica| {
            copy.closed.is_empty()
                && !copy.removed
                && copy.role == StoredRole::Primary
                && Self::holds_a_lease(state, &copy.node_id)
        };
        state.actions.iter().any(|action| {
            action.shard_id == shard_id
                && action.target_node_id == node_id
                && Self::handed_over(state, action).is_some_and(is_open_primary)
        })
    }

    /// Fail while the copy that goes with `action` can take another write. What
    /// its node reported before it registered last does not count: the node can
    /// have come back with other files.
    pub(super) fn check_can_go(state: &StoredState, action: &StoredAction) -> Result<(), Status> {
        let Some(old) = Self::handed_over(state, action) else {
            return Ok(());
        };
        if old.closed_for == action.action_id && old.confirmed {
            return Ok(());
        }
        Err(Status::failed_precondition(format!(
            "node {:?} still takes writes for shard {:?} as far as the plane knows, so node {:?} \
             does not take it over yet",
            old.node_id, old.shard_id, action.target_node_id
        )))
    }

    /// The action that the copy is closed for with `report`.
    ///
    /// When its node wants to let clients in again, an action that it was closed
    /// for can't be completed with that any more, and goes on under another
    /// number. Refused when the node takes its copy for the primary and another
    /// one is: that has all rows up to here, and would lack the next.
    pub(super) fn closed_for(
        state: &mut StoredState,
        report: &ShardReplicaState,
        node_id: &str,
    ) -> Result<u64, Status> {
        let held = state.replicas.get(&replica_key(&report.shard_id, node_id));
        let Some(held) = held.filter(|held| held.closed_for != 0 && report.closed_for == 0) else {
            return Ok(report.closed_for);
        };
        let closed_for = held.closed_for;
        if !report.closed.is_empty() {
            // The node can't open its record of that either.
            return Ok(closed_for);
        }
        if report.role() == ShardReplicaRole::Primary && held.role != StoredRole::Primary {
            return Err(Status::failed_precondition(format!(
                "shard {:?} has moved away from node {node_id:?}, so its copy there takes no \
                 writes again",
                report.shard_id
            )));
        }
        let mut actions = state.actions.iter_mut();
        if let Some(action) = actions.find(|action| action.action_id == closed_for) {
            action.action_id = state.next_action;
            state.next_action = Self::action_id_after(state.next_action)?;
        }
        Ok(0)
    }

    pub(super) fn action_id_after(id: u64) -> Result<u64, Status> {
        id.checked_add(1)
            .ok_or_else(|| Status::resource_exhausted("placement action id space exhausted"))
    }
}
