//! The cluster plan a caller reads: nodes, routes, and pending actions.

use tonic::Status;

use crate::coordinator::TopologyRoute;
use crate::pb::{
    ClusterNode, ClusterNodeState, ClusterPlan, PlacementAction, RefusedPlacementAction,
    ShardReplicaRole, ShardReplicaState, SlotRange,
};

use super::state::{StoredNodeState, StoredRole, StoredState};
use super::DurableControlPlane;

impl DurableControlPlane {
    pub(super) fn plan(&self) -> Result<ClusterPlan, Status> {
        let state = self.lock_state()?;
        Ok(Self::plan_of(&state))
    }

    #[cfg(test)]
    pub(super) fn topology_routes(&self) -> Result<(u64, Vec<TopologyRoute>), Status> {
        let state = self.lock_state()?;
        Ok(Self::topology_routes_of(&state))
    }

    pub(super) fn topology_routes_of(state: &StoredState) -> (u64, Vec<TopologyRoute>) {
        (
            state.topology.generation,
            state
                .topology
                .routes
                .iter()
                .map(|route| TopologyRoute {
                    addr: route.addr.clone(),
                    replica: route.replica.clone(),
                    hash_range: Some((route.hash_lo, route.hash_hi)),
                    placement: None,
                    slot_offset: route.slot_offset,
                })
                .collect(),
        )
    }

    pub(super) fn plan_of(state: &StoredState) -> ClusterPlan {
        ClusterPlan {
            collection: state.collection.clone(),
            control_revision: state.revision,
            control_history: state.state_id.clone(),
            topology_generation: state.topology.generation,
            nodes: Self::plan_nodes(state),
            replicas: Self::plan_replicas(state),
            actions: Self::plan_actions(state),
            refused_actions: state
                .refused
                .iter()
                .map(|refusal| RefusedPlacementAction {
                    shard_id: refusal.shard_id.clone(),
                    kind: refusal.kind,
                    reason: refusal.reason.clone(),
                })
                .collect(),
            replaced_shards: (state.replaced.iter())
                .map(|replaced| crate::pb::ReplacedShard {
                    shard_id: replaced.shard_id.clone(),
                    generation: replaced.highest_generation(),
                    hash_lo: replaced.hash_lo,
                    hash_hi: replaced.hash_hi,
                    slot_offset: replaced.slot_offset,
                })
                .collect(),
            forced_promotions: state
                .forced_promotions
                .iter()
                .map(|forced| crate::pb::ForcedPromotion {
                    shard_id: forced.shard_id.clone(),
                    node_id: forced.node_id.clone(),
                    replaced_node_id: forced.replaced_node_id.clone(),
                    records_given_up: forced.records_given_up,
                    replaced_position: forced.replaced_position.clone().map(Into::into),
                    promoted_position: forced.promoted_position.clone().map(Into::into),
                    unix_ms: forced.unix_ms,
                })
                .collect(),
            topology_history: state
                .history
                .iter()
                .map(|topology| topology.generation)
                .collect(),
            topology: state
                .topology
                .routes
                .iter()
                .map(|route| crate::pb::PublishedTopologyShard {
                    addr: route.addr.clone(),
                    replica: route.replica.clone().unwrap_or_default(),
                    hash_lo: route.hash_lo,
                    hash_hi: route.hash_hi,
                    has_placement: false,
                    placement: 0,
                    slot_offset: route.slot_offset,
                })
                .collect(),
        }
    }

    fn plan_nodes(state: &StoredState) -> Vec<ClusterNode> {
        state
            .nodes
            .values()
            .map(|node| ClusterNode {
                collection: state.collection.clone(),
                node_id: node.node_id.clone(),
                addr: node.addr.clone(),
                state: match node.state {
                    StoredNodeState::Active => ClusterNodeState::Active as i32,
                    StoredNodeState::Draining => ClusterNodeState::Draining as i32,
                    StoredNodeState::Expired => ClusterNodeState::Expired as i32,
                },
                expires_unix_ms: node.expires_unix_ms,
                capacity: Some((&node.capacity).into()),
            })
            .collect()
    }

    fn plan_replicas(state: &StoredState) -> Vec<ShardReplicaState> {
        state
            .replicas
            .values()
            .map(|replica| ShardReplicaState {
                collection: state.collection.clone(),
                shard_id: replica.shard_id.clone(),
                node_id: replica.node_id.clone(),
                addr: replica.addr.clone(),
                generation: replica.generation,
                hash_lo: replica.hash_lo,
                hash_hi: replica.hash_hi,
                slot_offset: replica.slot_offset,
                slot_limit: replica.slot_limit,
                rows: replica.rows,
                bytes: replica.bytes,
                role: match replica.role {
                    StoredRole::Primary => ShardReplicaRole::Primary as i32,
                    StoredRole::Replica => ShardReplicaRole::Replica as i32,
                },
                ready: replica.ready,
                scoring_fingerprint: replica.scoring_fingerprint.clone(),
                analysis_fingerprint: replica.analysis_fingerprint.clone(),
                immutable_segments: replica.immutable_segments,
                tombstones: replica.tombstones,
                log_position: replica.log_position.clone().map(Into::into),
                rows_past_position: replica.rows_past_position,
                parts_past_position: replica.parts_past_position,
                first_log_id: replica.first_log_id.clone(),
                closed: replica.closed.clone(),
                closed_for: replica.closed_for,
                asks_to_close_for: replica.asks_to_close_for,
                removed: replica.removed,
                given_up: replica.given_up,
                configured: replica.configured,
                keeps_its_rows: replica.keeps_its_rows,
            })
            .collect()
    }

    pub(super) fn plan_actions(state: &StoredState) -> Vec<PlacementAction> {
        state
            .actions
            .iter()
            .filter(|action| !Self::drops_the_last_copy(state, action))
            .map(|action| PlacementAction {
                hands_over: Self::hands_over(state, action),
                collection: state.collection.clone(),
                action_id: action.action_id,
                kind: action.kind,
                shard_id: action.shard_id.clone(),
                peer_shard_id: action.peer_shard_id.clone(),
                peer_source_generation: action.peer_source_generation,
                source_node_id: action.source_node_id.clone(),
                target_node_id: action.target_node_id.clone(),
                source_generation: action.source_generation,
                target_generation: action.target_generation,
                hash_lo: action.hash_lo,
                hash_hi: action.hash_hi,
                reason: action.reason.clone(),
                child_slot_ranges: action
                    .child_slot_ranges
                    .iter()
                    .map(|&(slot_offset, slot_limit)| SlotRange {
                        slot_offset,
                        slot_limit,
                    })
                    .collect(),
            })
            .collect()
    }
}
