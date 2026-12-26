//! Per-shard reconciliation: promotion, replica copies, and rewrites.

use std::collections::BTreeSet;

use tonic::Status;

use crate::control_plane::actions::is_current;
use crate::control_plane::state::{
    replica_key, ActionSpec, StoredAction, StoredNodeState, StoredRefusal, StoredReplica,
    StoredRole, StoredState,
};
use crate::control_plane::DurableControlPlane;
use crate::pb::PlacementActionKind;

impl DurableControlPlane {
    pub(in crate::control_plane) fn active_node(state: &StoredState, node_id: &str) -> bool {
        state
            .nodes
            .get(node_id)
            .is_some_and(|node| node.state == StoredNodeState::Active)
    }

    /// Whether the node is there, also when it is to be emptied.
    pub(in crate::control_plane) fn holds_a_lease(state: &StoredState, node_id: &str) -> bool {
        let node = state.nodes.get(node_id);
        node.is_some_and(|node| node.state != StoredNodeState::Expired)
    }

    fn choose_target(
        state: &StoredState,
        can_be: impl Fn(&str) -> bool,
        source_domain: &str,
    ) -> Option<String> {
        state
            .nodes
            .values()
            .filter(|node| node.state == StoredNodeState::Active)
            .filter(|node| can_be(&node.node_id))
            .min_by(|left, right| {
                let left_same = (!source_domain.is_empty()
                    && left.capacity.failure_domain == source_domain)
                    as u8;
                let right_same = (!source_domain.is_empty()
                    && right.capacity.failure_domain == source_domain)
                    as u8;
                left_same.cmp(&right_same).then_with(|| {
                    let left_total = left.capacity.disk_bytes.max(1);
                    let right_total = right.capacity.disk_bytes.max(1);
                    let left_used = u128::from(left.capacity.used_disk_bytes);
                    let right_used = u128::from(right.capacity.used_disk_bytes);
                    (left_used * u128::from(right_total))
                        .cmp(&(right_used * u128::from(left_total)))
                        .then_with(|| left.node_id.cmp(&right.node_id))
                })
            })
            .map(|node| node.node_id.clone())
    }

    pub(in crate::control_plane) fn push_action(
        state: &mut StoredState,
        shard: &StoredReplica,
        spec: ActionSpec<'_>,
    ) -> Result<(), Status> {
        if state.actions.iter().any(|action| {
            action.kind == spec.kind as i32
                && action.shard_id == shard.shard_id
                && action.target_node_id == spec.target_node_id
        }) {
            return Ok(());
        }
        let action_id = state.next_action;
        state.next_action = Self::action_id_after(action_id)?;
        state.actions.push(StoredAction {
            action_id,
            kind: spec.kind as i32,
            shard_id: shard.shard_id.clone(),
            peer_shard_id: spec.peer_shard_id,
            peer_source_generation: spec.peer_source_generation,
            source_node_id: shard.node_id.clone(),
            target_node_id: spec.target_node_id,
            source_generation: shard.generation,
            target_generation: spec.target_generation,
            hash_lo: shard.hash_lo,
            hash_hi: shard.hash_hi,
            reason: spec.reason.to_string(),
            child_slot_ranges: spec.child_slot_ranges,
        });
        Ok(())
    }

    /// Reconcile one shard: restore a primary, then queue the copy or
    /// rewrite its ready primary needs.
    pub(super) fn reconcile_shard(
        &self,
        state: &mut StoredState,
        shard_id: &str,
    ) -> Result<(), Status> {
        Self::promote_ready_replica(state, shard_id);
        let primary = state
            .replicas
            .values()
            .find(|replica| {
                replica.shard_id == shard_id && replica.role == StoredRole::Primary && replica.ready
            })
            .cloned();
        let Some(primary) = primary else {
            return Ok(());
        };
        Self::end_outdated(state, &primary);
        let primary_state = state
            .nodes
            .get(&primary.node_id)
            .map(|node| node.state)
            .unwrap_or(StoredNodeState::Expired);
        self.queue_copy(state, &primary, primary_state)?;
        self.queue_rewrite(state, &primary, primary_state)
    }

    /// Take back what was planned for an earlier primary of the shard, or for
    /// an earlier generation. The result would be refused, and as long as it is
    /// queued, nothing else is planned in its place. So it is with a copy of one
    /// that is gone, and one to a node that is to be emptied by now.
    fn end_outdated(state: &mut StoredState, primary: &StoredReplica) {
        let (copies, nodes) = (&state.replicas, &state.nodes);
        let is_in_vain = |action: &StoredAction| {
            let source = copies.get(&replica_key(&action.shard_id, &action.source_node_id));
            let target = nodes.get(&action.target_node_id);
            let has_to_go = target.is_some_and(|it| it.state == StoredNodeState::Draining);
            action.kind == PlacementActionKind::CopyReplica as i32
                && (source.is_some_and(|source| source.removed)
                    || has_to_go && action.target_node_id != primary.node_id)
        };
        state.actions.retain(|action| {
            action.shard_id != primary.shard_id
                || is_current(action, primary) && !is_in_vain(action)
        });
    }

    /// Whether the node that is to do `action` is there. One that is lost can
    /// be away for good, so what it has left to do holds nothing else off.
    pub(super) fn is_under_way(state: &StoredState, action: &StoredAction) -> bool {
        Self::holds_a_lease(state, &action.target_node_id)
    }

    /// When the shard's ready primary is missing or its node is lost, the
    /// ready replica on an active node with the highest generation becomes the
    /// primary and every other copy a replica. A closed primary keeps its place
    /// until its node's lease ends. One that is to go, because its node is to be
    /// emptied or it moves, hands the shard over ([`super::super::moves`]): it can
    /// have writes that no replica has, and take more.
    fn promote_ready_replica(state: &mut StoredState, shard_id: &str) {
        if let Some(refusal) = Self::waits_for_its_primary(state, shard_id) {
            state.refused.push(refusal);
            return;
        }
        let replicas: Vec<StoredReplica> = state
            .replicas
            .values()
            .filter(|replica| replica.shard_id == shard_id && replica.ready)
            .cloned()
            .collect();
        let primary_available = replicas
            .iter()
            .find(|replica| replica.role == StoredRole::Primary)
            .is_some_and(|replica| Self::holds_a_lease(state, &replica.node_id));
        if primary_available {
            return;
        }
        let Some(promote) = replicas
            .into_iter()
            .filter(|replica| replica.role == StoredRole::Replica)
            .filter(|replica| Self::active_node(state, &replica.node_id))
            .filter(|replica| !Self::moves_to(state, shard_id, &replica.node_id))
            .max_by_key(|replica| replica.generation)
        else {
            return;
        };
        for held in state
            .replicas
            .values_mut()
            .filter(|held| held.shard_id == shard_id)
        {
            held.role = if held.node_id == promote.node_id {
                StoredRole::Primary
            } else {
                StoredRole::Replica
            };
        }
        Self::keep_as_primary(state, &promote);
    }

    /// What the plan says of a shard whose primary is closed on a node that
    /// holds a lease.
    fn waits_for_its_primary(state: &StoredState, shard_id: &str) -> Option<StoredRefusal> {
        let mut copies = state.replicas.values();
        let primary = copies.find(|it| it.shard_id == shard_id && it.is_closed_primary())?;
        let node = state.nodes.get(&primary.node_id)?;
        (node.state != StoredNodeState::Expired).then(|| StoredRefusal {
            shard_id: shard_id.to_string(),
            kind: PlacementActionKind::PromoteReplica as i32,
            reason: format!(
                "shard {shard_id:?} takes no writes, and no other copy takes over: its primary on \
                 node {:?} is closed and can have writes that the others lack ({})",
                primary.node_id, primary.closed
            ),
        })
    }

    /// The nodes whose copy of the shard is closed. A copy that is still to be
    /// made on one of them is called off: the node leaves the files it has
    /// alone, and the shard is to have its copies on other nodes.
    fn closed_on(state: &mut StoredState, shard_id: &str) -> BTreeSet<String> {
        let copies = state.replicas.values();
        let closed = copies.filter(|it| it.shard_id == shard_id && it.is_closed());
        let nodes: BTreeSet<String> = closed.map(|it| it.node_id.clone()).collect();
        state.actions.retain(|action| {
            action.kind != PlacementActionKind::CopyReplica as i32
                || action.shard_id != shard_id
                || !nodes.contains(&action.target_node_id)
        });
        nodes
    }

    /// What the plan says when no node can take the copy that `primary` needs.
    fn no_target(
        state: &StoredState,
        primary: &StoredReplica,
        closed: &BTreeSet<String>,
    ) -> Option<StoredRefusal> {
        let shard_id = &primary.shard_id;
        let node = state.nodes.get(&primary.node_id)?;
        let mut reason = match node.state {
            StoredNodeState::Draining => format!(
                "node {:?} cannot be emptied: it serves shard {shard_id:?}, and no other active \
                 node is there to take a copy",
                primary.node_id
            ),
            _ if closed.is_empty() => return None,
            _ => format!(
                "shard {shard_id:?} has too few copies, and no other active node is there to \
                 take one"
            ),
        };
        for node_id in closed {
            let copy = state.replicas.get(&replica_key(shard_id, node_id))?;
            reason += &format!("; its copy on node {node_id:?} is closed ({})", copy.closed);
        }
        Some(StoredRefusal {
            shard_id: shard_id.clone(),
            kind: PlacementActionKind::CopyReplica as i32,
            reason,
        })
    }

    /// Queue a replica copy when the shard is under its replication
    /// factor or its primary's node is draining or expired.
    fn queue_copy(
        &self,
        state: &mut StoredState,
        primary: &StoredReplica,
        primary_state: StoredNodeState,
    ) -> Result<(), Status> {
        let shard_id = &primary.shard_id;
        let copy_nodes: Vec<String> = state
            .replicas
            .values()
            .filter(|replica| {
                replica.shard_id == primary.shard_id
                    && replica.ready
                    && replica.generation == primary.generation
                    && replica.scoring_fingerprint == primary.scoring_fingerprint
                    && replica.analyzes_like(primary)
            })
            .map(|replica| replica.node_id.clone())
            .collect();
        let closed = Self::closed_on(state, &primary.shard_id);
        let need_copy = copy_nodes.len() < self.policy.replication_factor
            || primary_state != StoredNodeState::Active;
        // One node is enough to take the shard over, and further copies come
        // after that. One that is lost can be away for good.
        let takes_over =
            |id: &String| Self::holds_a_lease(state, id) && Self::moves_to(state, shard_id, id);
        if !need_copy || copy_nodes.iter().any(takes_over) {
            return Ok(());
        }
        let source_domain = state
            .nodes
            .get(&primary.node_id)
            .map(|node| node.capacity.failure_domain.as_str())
            .unwrap_or("");
        let has_one = |id: &str| copy_nodes.iter().any(|it| it == id);
        let mut target = None;
        if primary_state == StoredNodeState::Draining {
            // It only needs the last rows to take the shard over.
            target = Self::choose_target(state, has_one, source_domain);
        }
        let is_free = |id: &str| !has_one(id) && !closed.contains(id);
        let target = target.or_else(|| Self::choose_target(state, is_free, source_domain));
        let Some(target) = target else {
            let refusal = Self::no_target(state, primary, &closed);
            state.refused.extend(refusal);
            return Ok(());
        };
        Self::push_action(
            state,
            primary,
            ActionSpec {
                kind: PlacementActionKind::CopyReplica,
                peer_shard_id: String::new(),
                peer_source_generation: 0,
                target_node_id: target,
                target_generation: primary.generation,
                reason: match primary_state {
                    StoredNodeState::Draining => "graceful drain",
                    StoredNodeState::Expired => "replace expired primary",
                    StoredNodeState::Active => "replication deficit",
                },
                child_slot_ranges: Vec::new(),
            },
        )
    }

    /// Queue a split or a compaction for a shard whose primary is active
    /// and has no copy under way: a rewrite never competes with a copy.
    fn queue_rewrite(
        &self,
        state: &mut StoredState,
        primary: &StoredReplica,
        primary_state: StoredNodeState,
    ) -> Result<(), Status> {
        let copy_pending = state.actions.iter().any(|action| {
            action.shard_id == primary.shard_id
                && action.kind == PlacementActionKind::CopyReplica as i32
                && Self::is_under_way(state, action)
        });
        if primary_state != StoredNodeState::Active || copy_pending {
            return Ok(());
        }
        let (kind, reason) =
            if primary.rows > self.policy.split_rows && primary.hash_lo < primary.hash_hi {
                (
                    PlacementActionKind::SplitShard,
                    "capacity-aware automatic split",
                )
            } else if primary.immutable_segments >= self.policy.compact_segments
                || (primary.rows > 0
                    && primary.tombstones.saturating_mul(1_000_000)
                        >= primary
                            .rows
                            .saturating_mul(u64::from(self.policy.compact_tombstone_ppm)))
            {
                (
                    PlacementActionKind::CompactShard,
                    "segment or tombstone compaction threshold",
                )
            } else {
                return Ok(());
            };
        let Some(target_generation) = primary.generation.checked_add(1) else {
            return Ok(());
        };
        let mut child_slot_ranges = Vec::new();
        if kind == PlacementActionKind::SplitShard {
            let queued = state.actions.iter().any(|action| {
                action.kind == kind as i32
                    && action.shard_id == primary.shard_id
                    && action.target_node_id == primary.node_id
            });
            if queued {
                return Ok(());
            }
            match reserve_split_ranges(state, primary) {
                Ok(ranges) => child_slot_ranges = ranges,
                Err(reason) => {
                    state.refused.push(StoredRefusal {
                        shard_id: primary.shard_id.clone(),
                        kind: kind as i32,
                        reason,
                    });
                    return Ok(());
                }
            }
        }
        Self::push_action(
            state,
            primary,
            ActionSpec {
                kind,
                peer_shard_id: String::new(),
                peer_source_generation: 0,
                target_node_id: primary.node_id.clone(),
                target_generation,
                reason,
                child_slot_ranges,
            },
        )
    }
}

/// The two children's id ranges for a split of `primary`: above every
/// recorded shard's limit and every range a queued split holds, each a
/// span of the source's rows rounded up to a mebi. Refused, naming them,
/// while any recorded shard states no limit, since its ids could grow
/// into the children's ranges.
fn reserve_split_ranges(
    state: &StoredState,
    primary: &StoredReplica,
) -> Result<Vec<(u64, u64)>, String> {
    let unlimited: BTreeSet<&str> = state
        .replicas
        .values()
        .filter(|replica| replica.slot_limit.is_none())
        .map(|replica| replica.shard_id.as_str())
        .collect();
    if !unlimited.is_empty() {
        let names: Vec<String> = unlimited.iter().map(|id| format!("{id:?}")).collect();
        return Err(format!(
            "split of shard {:?} not queued: shard(s) {} state no slot limit, so their ids \
             could grow into the children's ranges; give every shard a slot_limit \
             (docs/cluster-control.md, \"Shard split\")",
            primary.shard_id,
            names.join(", ")
        ));
    }
    let reserved = state
        .actions
        .iter()
        .flat_map(|action| action.child_slot_ranges.iter().map(|range| range.1));
    let known_top = state
        .replicas
        .values()
        .filter_map(|replica| replica.slot_limit)
        .chain(reserved)
        .max()
        .unwrap_or(0);
    let span = primary.rows.saturating_add(1).div_ceil(1 << 20).max(1) << 20;
    let ranges = known_top.div_ceil(span).checked_mul(span).and_then(|base| {
        let middle = base.checked_add(span)?;
        Some(vec![(base, middle), (middle, middle.checked_add(span)?)])
    });
    ranges.ok_or_else(|| {
        format!(
            "split of shard {:?} not queued: no id range of {span} ids is left above {known_top}",
            primary.shard_id
        )
    })
}
