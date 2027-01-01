//! Forced promotion: an operator makes a named replica the primary of a
//! shard the plane will not promote on its own, and the plane records
//! what that gave up.

use tonic::Status;

use crate::pb::ForcePromoteReplicaRequest;

use super::state::{
    replica_key, StoredForcedPromotion, StoredLogPosition, StoredNodeState, StoredReplica,
    StoredRole, StoredState,
};
use super::DurableControlPlane;

impl DurableControlPlane {
    pub(super) fn force_promote(
        &self,
        request: ForcePromoteReplicaRequest,
        now: u64,
    ) -> Result<(), Status> {
        if !request.accept_record_loss {
            let state = self.lock_state()?;
            let copy = replica_key(&request.shard_id, &request.node_id);
            let copy = state.replicas.get(&copy);
            let lacks = copy.map(|copy| format!(" ({})", Self::known_to_lack(&state, copy)));
            return Err(Status::invalid_argument(format!(
                "ForcePromoteReplica needs accept_record_loss = true: the records the replica \
                 has not applied are lost{}",
                lacks.unwrap_or_default()
            )));
        }
        let mut state = self.lock_state()?;
        let revision = state
            .revision
            .checked_add(1)
            .ok_or_else(|| Status::resource_exhausted("control revision overflow"))?;
        let before = state.clone();
        let forced = Self::forced_promotion(&state, &request, now)?;
        Self::make_primary(&mut state, &request.shard_id, &request.node_id);
        // What it has is the shard now. Otherwise a ready copy that has more would take
        // over from it at once, and this would name the wrong one.
        let key = replica_key(&request.shard_id, &request.node_id);
        if let Some(copy) = state.replicas.get_mut(&key) {
            copy.ready = true;
        }
        eprintln!(
            "warning: control plane: forced promotion of shard {:?} to node {:?} in place of \
             node {:?}; records given up: {}",
            forced.shard_id,
            forced.node_id,
            forced.replaced_node_id,
            forced.records_given_up.map_or_else(
                || "unknown".to_string(),
                |count| format!("{count}, up to its last report")
            )
        );
        state.forced_promotions.push(forced);
        state.revision = revision;
        if let Err(error) = self.persist_locked(&state) {
            *state = before;
            return Err(Status::internal(error));
        }
        Ok(())
    }

    /// Why no operator can have `copy` lead, if so. One that is not ready can be far from
    /// whole, unless its node keeps its rows: that one has had a whole image, and an
    /// operator can say that its rows are to be the shard's.
    pub(super) fn why_it_cannot_lead(
        state: &StoredState,
        copy: &StoredReplica,
    ) -> Option<&'static str> {
        if copy.role != StoredRole::Replica {
            return Some("it is the primary");
        }
        if !Self::active_node(state, &copy.node_id) {
            return Some("its node is away or is being emptied");
        }
        if copy.is_closed() || copy.removed {
            return Some("its node does not serve the copy");
        }
        (!copy.ready && !copy.keeps_its_rows).then_some(
            "the copy is not ready, and its node does not say that it keeps rows of its own, so \
             it can lack any part of the shard",
        )
    }

    /// Check the request against the state and describe the promotion.
    fn forced_promotion(
        state: &StoredState,
        request: &ForcePromoteReplicaRequest,
        now: u64,
    ) -> Result<StoredForcedPromotion, Status> {
        let shard = &request.shard_id;
        let target = state
            .replicas
            .get(&replica_key(shard, &request.node_id))
            .ok_or_else(|| {
                Status::not_found(format!(
                    "node {:?} holds no copy of shard {shard:?}",
                    request.node_id
                ))
            })?;
        let active = |node_id: &str| {
            state
                .nodes
                .get(node_id)
                .is_some_and(|node| node.state == StoredNodeState::Active)
        };
        if let Some(why) = Self::why_it_cannot_lead(state, target) {
            return Err(Status::failed_precondition(format!(
                "node {:?}'s copy of shard {shard:?} is not a ready replica on an active node: \
                 {why}",
                request.node_id
            )));
        }
        let primary: Option<&StoredReplica> = state
            .replicas
            .values()
            .find(|held| &held.shard_id == shard && held.role == StoredRole::Primary);
        // As in reconcile: a primary serves while its node holds a lease, also
        // while that node is emptied.
        if let Some(primary) = primary.filter(|it| it.ready) {
            if Self::holds_a_lease(state, &primary.node_id) {
                let instead = match active(&primary.node_id) {
                    true => "drain that node to move the primary instead",
                    false => "that node is being emptied and hands the shard over to a ready copy",
                };
                return Err(Status::failed_precondition(format!(
                    "shard {shard:?} has a serving primary on node {:?}, which holds a lease; \
                     {instead}",
                    primary.node_id
                )));
            }
        }
        // One that is not ready can still take a write for as long as it has not heard
        // that it is not to.
        if let Some(primary) = primary {
            let node = state.nodes.get(&primary.node_id);
            let can_write = node.is_some_and(|node| node.grants.contains_key(shard));
            if can_write && Self::holds_a_lease(state, &primary.node_id) {
                return Err(Status::failed_precondition(format!(
                    "node {:?} can still take writes for shard {shard:?}, and no other copy would \
                     get them. Stop that node, and force the promotion once its lease has ended",
                    primary.node_id
                )));
            }
        }
        let replaced_position = primary.and_then(|primary| primary.log_position.clone());
        let positions = replaced_position.as_ref().zip(target.log_position.as_ref());
        Ok(StoredForcedPromotion {
            shard_id: shard.clone(),
            node_id: request.node_id.clone(),
            replaced_node_id: primary
                .map(|primary| primary.node_id.clone())
                .unwrap_or_default(),
            records_given_up: positions.and_then(|(from, to)| records_past(from, to)),
            replaced_position,
            promoted_position: target.log_position.clone(),
            unix_ms: now,
        })
    }
}

/// How many records a log at `from` has that a copy at `to` lacks, if their clocks are one
/// up to some record.
fn records_past(from: &StoredLogPosition, to: &StoredLogPosition) -> Option<u64> {
    let shared = match from.same_clocks(to) {
        true => Some(to.clock),
        false => from.parted_from(to),
    };
    shared.map(|end| from.clock.saturating_sub(end))
}
