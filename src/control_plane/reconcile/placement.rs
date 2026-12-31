//! Per-shard reconciliation: promotion, replica copies, and rewrites.

use std::collections::BTreeSet;

use tonic::Status;

use super::absent::has_all_of;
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
        now: u64,
    ) -> Result<(), Status> {
        Self::promote_ready_replica(state, shard_id, now);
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

    /// When the shard's ready primary is missing or its node is lost, its
    /// [`Self::successor`] becomes the primary and every other copy a replica. With
    /// none that has every row, the shard stays without a primary, and
    /// `ClusterPlan.refused_actions` says why. A closed primary keeps its place until
    /// its node's lease ends, and one that can still take writes until it can't. A
    /// primary an operator gave up is replaced by the furthest replica in its log
    /// ([`Self::take_over_from_given_up`]).
    fn promote_ready_replica(state: &mut StoredState, shard_id: &str, now: u64) {
        if let Some(refusal) = Self::waits_for_its_primary(state, shard_id) {
            state.refused.push(refusal);
            return;
        }
        let promote = match Self::successor(state, shard_id) {
            None => return,
            Some(Ok(copy)) => copy.node_id.clone(),
            Some(Err(reason)) => {
                // No copy has every write; an operator can have given the
                // primary up.
                let primary = Self::primary_on_record(state, shard_id);
                if let Some(given_up) = primary.filter(|it| Self::given_up(it)).cloned() {
                    let copies = Self::candidates(state, shard_id).cloned();
                    let copies: Vec<StoredReplica> = copies.collect();
                    let copies: Vec<&StoredReplica> = copies.iter().collect();
                    Self::take_over_from_given_up(state, &given_up, &copies, now, reason);
                    return;
                }
                state.refused.push(StoredRefusal {
                    shard_id: shard_id.to_string(),
                    kind: PlacementActionKind::PromoteReplica as i32,
                    reason,
                });
                return;
            }
        };
        if let Some(refusal) = Self::waits_for_the_writer(state, shard_id) {
            state.refused.push(refusal);
            return;
        }
        Self::make_primary(state, shard_id, &promote);
    }

    /// The copy on `node_id` is the primary of the shard from now on. The others were
    /// made of the primary before it, and lack each row that this one takes.
    pub(in crate::control_plane) fn make_primary(
        state: &mut StoredState,
        shard_id: &str,
        node_id: &str,
    ) {
        let copies = state.replicas.values_mut();
        for copy in copies.filter(|copy| copy.shard_id == shard_id) {
            let leads = copy.node_id == node_id;
            copy.is_of_an_earlier_primary = !leads;
            copy.role = match leads {
                true => StoredRole::Primary,
                false => StoredRole::Replica,
            };
        }
        let key = replica_key(shard_id, node_id);
        if let Some(promoted) = state.replicas.get(&key).cloned() {
            Self::keep_as_primary(state, &promoted);
        }
    }

    /// The copy that is to replace the shard's primary, or why none can. Nothing when
    /// a ready primary is on a node that is there, or no other copy is ready on an
    /// active node. Its node has to have reported it since that registered last
    /// ([`StoredReplica::is_sure`]), because it can have come back with another disk.
    /// Then it has to have every row that the primary last reported
    /// ([`caught_up_replica`]). A primary that is to go, because its node is to be
    /// emptied or it moves, hands the shard over ([`super::super::moves`]): it can
    /// have writes that no replica has, and take more.
    pub(in crate::control_plane) fn successor<'a>(
        state: &'a StoredState,
        shard_id: &'a str,
    ) -> Option<Result<&'a StoredReplica, String>> {
        let primary = Self::primary_on_record(state, shard_id);
        if primary.is_some_and(|it| it.ready && Self::holds_a_lease(state, &it.node_id)) {
            return None;
        }
        let candidates: Vec<&StoredReplica> = Self::candidates(state, shard_id).collect();
        let stays = |copy: &StoredReplica| crate::control_plane::replaced::stays(state, copy);
        let chosen =
            (!candidates.is_empty()).then(|| caught_up_replica(primary, &candidates, stays));
        chosen.map(|chosen| super::absent::unless_held_back(state, primary, chosen))
    }

    pub(in crate::control_plane) fn primary_on_record<'a>(
        state: &'a StoredState,
        shard_id: &str,
    ) -> Option<&'a StoredReplica> {
        let mut copies = state.replicas.values();
        copies.find(|it| it.shard_id == shard_id && it.role == StoredRole::Primary)
    }

    /// The ready copies of the shard on active nodes, each one reported since its node
    /// registered last ([`StoredReplica::is_sure`]). A copy with rows of another shard
    /// of the same name is none ([`Self::is_a_copy`]).
    fn candidates<'a>(
        state: &'a StoredState,
        shard_id: &'a str,
    ) -> impl Iterator<Item = &'a StoredReplica> {
        let copies = state.replicas.values();
        copies
            .filter(move |copy| copy.shard_id == shard_id)
            .filter(|copy| copy.role == StoredRole::Replica && copy.is_sure())
            .filter(|copy| Self::active_node(state, &copy.node_id))
            .filter(|copy| Self::is_a_copy(state, copy))
            .filter(move |copy| !Self::moves_to(state, shard_id, &copy.node_id))
    }

    /// The other nodes that take no copy of the shard, because theirs is closed or
    /// in their configuration, or has rows of another shard. One that is still to be made there is called off: the
    /// node leaves what it has alone, and the shard is to have copies elsewhere.
    fn takes_no_copy(state: &mut StoredState, primary: &StoredReplica) -> BTreeSet<String> {
        let shard_id = &primary.shard_id;
        let others = state.replicas.values();
        let others = others.filter(|it| it.shard_id == *shard_id && it.node_id != primary.node_id);
        let kept = others.filter(|it| it.stays_as_it_is() || it.begins_unlike(primary));
        let nodes: BTreeSet<String> = kept.map(|it| it.node_id.clone()).collect();
        state.actions.retain(|action| {
            action.kind != PlacementActionKind::CopyReplica as i32
                || action.shard_id != *shard_id
                || !nodes.contains(&action.target_node_id)
        });
        nodes
    }

    /// Queue a replica copy when the shard is under its replication
    /// factor or its primary's node is draining or expired. While the primary may have to
    /// give way ([`Self::may_give_way`]) it gets none: a copy would settle that. A copy
    /// made before another one took over ([`StoredReplica::is_of_an_earlier_primary`])
    /// counts for nothing here: its node takes no rows of the new primary until it has
    /// an image, so the rows taken since are on the primary's node alone. It can still
    /// take the shard over by [`Self::successor`]'s rules.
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
                    && !replica.is_of_an_earlier_primary
                    && !replica.begins_unlike(primary)
                    && replica.generation == primary.generation
                    && replica.scoring_fingerprint == primary.scoring_fingerprint
                    && replica.analyzes_like(primary)
            })
            .map(|replica| replica.node_id.clone())
            .collect();
        let kept = Self::takes_no_copy(state, primary);
        let under_way = Self::copies_under_way(state, primary, &copy_nodes);
        let need_copy = copy_nodes.len() + under_way < self.policy.replication_factor
            || primary_state != StoredNodeState::Active;
        // One node is enough to take the shard over, and further copies come
        // after that. One that is lost can be away for good.
        let takes_over =
            |id: &String| Self::holds_a_lease(state, id) && Self::moves_to(state, shard_id, id);
        let waits = Self::may_give_way(state, primary);
        if !need_copy || waits || copy_nodes.iter().any(takes_over) {
            return Ok(());
        }
        let source_domain = state
            .nodes
            .get(&primary.node_id)
            .map(|node| node.capacity.failure_domain.as_str())
            .unwrap_or("");
        let has_one = |id: &str| copy_nodes.iter().any(|it| it == id) && !kept.contains(id);
        let mut target = None;
        if primary_state == StoredNodeState::Draining {
            // It only needs the last rows to take the shard over.
            target = Self::choose_target(state, has_one, source_domain);
        }
        // A node that is emptied is an operator's choice; short of that, no image
        // replaces records that only an old copy can have.
        let is_emptied = primary_state == StoredNodeState::Draining;
        let own = (!is_emptied).then(|| Self::with_records_of_its_own(state, primary));
        let own = own.unwrap_or_default();
        let is_free = |id: &str| !has_one(id) && !kept.contains(id) && !own.contains(id);
        let target = target.or_else(|| Self::choose_target(state, is_free, source_domain));
        let Some(target) = target else {
            let refusal = Self::no_target(state, primary, &kept, &own);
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

    /// How many copies of the shard are on their way to nodes that have none of
    /// `copies`: each one fills a place that is short, so no second is planned for it.
    fn copies_under_way(state: &StoredState, primary: &StoredReplica, copies: &[String]) -> usize {
        let actions = state.actions.iter();
        let mut targets: BTreeSet<&str> = actions
            .filter(|action| {
                action.shard_id == primary.shard_id
                    && action.kind == PlacementActionKind::CopyReplica as i32
                    && Self::is_under_way(state, action)
            })
            .map(|action| action.target_node_id.as_str())
            .collect();
        targets.retain(|id| !copies.iter().any(|it| it == id));
        targets.len()
    }

    /// The active nodes whose copy of the shard was made before `primary` took over and
    /// can have records that `primary` lacks: no log position shows that `primary`
    /// has every record of it. A copy that led states none until it has an image. A
    /// position stated before a node was lost or signed on again says nothing of now,
    /// so only one confirmed on both sides counts.
    fn with_records_of_its_own(state: &StoredState, primary: &StoredReplica) -> BTreeSet<String> {
        let target = primary.log_position.as_ref().filter(|_| primary.confirmed);
        let has_all = |copy: &StoredReplica| {
            copy.confirmed && target.is_some_and(|target| has_all_of(primary, copy, target))
        };
        let copies = state.replicas.values();
        copies
            .filter(|copy| copy.shard_id == primary.shard_id && copy.node_id != primary.node_id)
            .filter(|copy| copy.is_of_an_earlier_primary && !copy.removed && !has_all(copy))
            .filter(|copy| Self::active_node(state, &copy.node_id))
            .map(|copy| copy.node_id.clone())
            .collect()
    }

    fn is_to_split(&self, state: &StoredState, primary: &StoredReplica) -> bool {
        primary.rows > self.policy.split_rows
            && primary.hash_lo < primary.hash_hi
            && !Self::shares_its_name(state, primary)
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
        let (kind, reason) = if self.is_to_split(state, primary) {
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
        let base = match kind {
            PlacementActionKind::SplitShard => {
                super::super::replaced::highest_generation(state, &primary.shard_id)
            }
            _ => primary.generation,
        };
        let Some(target_generation) = base.max(primary.generation).checked_add(1) else {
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

/// The replica to promote in place of `primary`: of the `candidates` whose
/// log position has every record of the one the primary last reported, with as
/// many rows, the ones that no other has all of and more ([`has_all_of`]; two
/// logs compare only over a compaction that made the one from the other).
/// Among those, which are alike, one that `stays` (no removal of it is
/// queued) before one that is to go, then the higher generation, then the
/// lower node id. Copies in two logs of which neither has all of the other
/// make no choice: the refusal names them. A shard whose primary record is
/// gone, or stated no position, has no replica the plane can show holds its
/// acknowledged writes.
fn caught_up_replica<'a>(
    primary: Option<&StoredReplica>,
    candidates: &[&'a StoredReplica],
    stays: impl Fn(&StoredReplica) -> bool,
) -> Result<&'a StoredReplica, String> {
    let shard = &candidates[0].shard_id;
    let Some(primary) = primary else {
        return Err(format!(
            "shard {shard:?} has no primary record, so no replica can be shown to hold the \
             writes a primary acknowledged; force one with ForcePromoteReplica"
        ));
    };
    let Some(target) = &primary.log_position else {
        return Err(format!(
            "shard {shard:?}: primary on node {:?} stated no log position, so no replica can be \
             shown to hold its acknowledged writes; bring node {:?} back or force a replica \
             with ForcePromoteReplica",
            primary.node_id, primary.node_id
        ));
    };
    if let Some(refusal) = super::unplaced::unplaced_copies(shard, primary, target, candidates) {
        return Err(refusal);
    }
    let caught_up = |replica: &&&StoredReplica| {
        replica.log_position.as_ref().is_some_and(|position| {
            // A compaction drops the rows deleted before it.
            let has_rows = replica.rows >= primary.rows || position.can_have_fewer_rows(target);
            position.has_all_of(target) && has_rows
        })
    };
    let caught: Vec<&StoredReplica> = candidates.iter().filter(caught_up).copied().collect();
    // Drop each copy that another one has all of and more. Clocks compare only
    // within one log: a compaction numbers the records anew.
    let dominated = |one: &&StoredReplica| {
        let all_of = |one, other| has_all_of(one, other, target);
        (caught.iter()).any(|other| all_of(other, one) && !all_of(one, other))
    };
    let furthest: Vec<&StoredReplica> =
        caught.iter().filter(|it| !dominated(it)).copied().collect();
    let alike =
        |one: &&StoredReplica| (furthest.iter()).all(|other| has_all_of(one, other, target));
    if furthest.iter().all(alike) {
        let best = furthest.into_iter().max_by_key(|replica| {
            let node = std::cmp::Reverse(replica.node_id.clone());
            (stays(replica), replica.generation, node)
        });
        if let Some(best) = best {
            return Ok(best);
        }
    } else {
        let nodes: Vec<&str> = furthest.iter().map(|it| it.node_id.as_str()).collect();
        return Err(format!(
            "shard {shard:?} has no primary: the ready copies on nodes {nodes:?} have each \
             applied through the last report of the primary on node {:?}, but stand in logs of \
             which neither has all that the other has; the plane waits for a report that \
             settles it, or force one with ForcePromoteReplica",
            primary.node_id
        ));
    }
    Err(super::refusals::none_caught_up(
        shard, primary, target, candidates,
    ))
}
