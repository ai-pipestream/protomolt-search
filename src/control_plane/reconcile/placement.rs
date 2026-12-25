//! Per-shard reconciliation: promotion, replica copies, and rewrites.

use std::collections::BTreeSet;

use tonic::Status;

use crate::control_plane::state::{
    replica_key, ActionSpec, StoredAction, StoredLogPosition, StoredNodeState, StoredRefusal,
    StoredReplica, StoredRole, StoredState,
};
use crate::control_plane::DurableControlPlane;
use crate::pb::PlacementActionKind;

impl DurableControlPlane {
    pub(super) fn active_node(state: &StoredState, node_id: &str) -> bool {
        state
            .nodes
            .get(node_id)
            .is_some_and(|node| node.state == StoredNodeState::Active)
    }

    fn choose_target(
        state: &StoredState,
        excluded: &BTreeSet<String>,
        source_domain: &str,
    ) -> Option<String> {
        state
            .nodes
            .values()
            .filter(|node| node.state == StoredNodeState::Active)
            .filter(|node| !excluded.contains(&node.node_id))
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
        state.next_action = state
            .next_action
            .checked_add(1)
            .ok_or_else(|| Status::resource_exhausted("placement action id space exhausted"))?;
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
        let primary_state = state
            .nodes
            .get(&primary.node_id)
            .map(|node| node.state)
            .unwrap_or(StoredNodeState::Expired);
        self.queue_copy(state, &primary, primary_state)?;
        self.queue_rewrite(state, &primary, primary_state)
    }

    /// When the shard's ready primary is missing or its node is not
    /// active, a ready replica on an active node becomes the primary, but
    /// only one that has applied through the primary's last reported log
    /// position ([`caught_up_replica`]); the furthest along wins. With
    /// none, the shard stays without a primary and the refusal names each
    /// replica's position (`ClusterPlan.refused_actions`).
    fn promote_ready_replica(state: &mut StoredState, shard_id: &str) {
        let copies: Vec<StoredReplica> = state
            .replicas
            .values()
            .filter(|replica| replica.shard_id == shard_id)
            .cloned()
            .collect();
        let primary = copies
            .iter()
            .find(|replica| replica.role == StoredRole::Primary);
        if primary
            .is_some_and(|primary| primary.ready && Self::active_node(state, &primary.node_id))
        {
            return;
        }
        let candidates: Vec<&StoredReplica> = copies
            .iter()
            .filter(|replica| replica.role == StoredRole::Replica && replica.ready)
            .filter(|replica| Self::active_node(state, &replica.node_id))
            .collect();
        if candidates.is_empty() {
            return;
        }
        let promote = match caught_up_replica(primary, &candidates) {
            Ok(promote) => promote.node_id.clone(),
            Err(reason) => {
                state.refused.push(StoredRefusal {
                    shard_id: shard_id.to_string(),
                    kind: PlacementActionKind::PromoteReplica as i32,
                    reason,
                });
                return;
            }
        };
        Self::make_primary(state, shard_id, &promote);
    }

    /// Make `node_id`'s copy of `shard_id` the primary and every other
    /// copy a replica.
    pub(in crate::control_plane) fn make_primary(
        state: &mut StoredState,
        shard_id: &str,
        node_id: &str,
    ) {
        for held in state
            .replicas
            .values_mut()
            .filter(|held| held.shard_id == shard_id)
        {
            held.role = if held.node_id == node_id {
                StoredRole::Primary
            } else {
                StoredRole::Replica
            };
        }
    }

    /// Queue a replica copy when the shard is under its replication
    /// factor or its primary's node is draining or expired. Only copies
    /// that count ([`copy_counts`]) meet the factor. A new copy goes to a
    /// node with no copy of the shard, else over a stale one; once the
    /// counted copies meet the factor, the stale copies are dropped. A
    /// copy whose standing is not known yet is left alone.
    fn queue_copy(
        &self,
        state: &mut StoredState,
        primary: &StoredReplica,
        primary_state: StoredNodeState,
    ) -> Result<(), Status> {
        let copies = Copies::of(state, primary);
        Self::list_unconfirmed(state, primary, &copies.unconfirmed);
        let need_copy = copies.counted.len() < self.policy.replication_factor
            || primary_state != StoredNodeState::Active;
        if !need_copy {
            return Self::drop_stale_copies(state, primary, &copies.stale);
        }
        let source_domain = state
            .nodes
            .get(&primary.node_id)
            .map(|node| node.capacity.failure_domain.clone())
            .unwrap_or_default();
        let kept: BTreeSet<String> = copies.counted.union(&copies.unconfirmed).cloned().collect();
        let with_copy = kept.union(&copies.stale).cloned().collect();
        let Some(target) = Self::choose_target(state, &with_copy, &source_domain)
            .or_else(|| Self::choose_target(state, &kept, &source_domain))
        else {
            return Ok(());
        };
        let reason = if primary_state == StoredNodeState::Draining {
            "graceful drain"
        } else if primary_state == StoredNodeState::Expired {
            "replace expired primary"
        } else if copies.stale.contains(&target) {
            "replace a copy left in another log"
        } else {
            "replication deficit"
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
                reason,
                child_slot_ranges: Vec::new(),
            },
        )
    }

    /// List each unconfirmed copy in the plan's refused actions, with what
    /// it waits for, so one that never resolves is seen.
    fn list_unconfirmed(state: &mut StoredState, primary: &StoredReplica, nodes: &BTreeSet<String>) {
        for node_id in nodes {
            let key = replica_key(&primary.shard_id, node_id);
            let Some(copy) = state.replicas.get(&key) else {
                continue;
            };
            let reason = match &copy.log_position {
                None => format!(
                    "shard {:?}: the copy on node {node_id:?} stated no log position, so it \
                     neither counts toward the replication factor nor is replaced until it \
                     reports one",
                    primary.shard_id
                ),
                Some(position) => format!(
                    "shard {:?}: the copy on node {node_id:?} is at clock {} of log {:?}, which \
                     the primary on node {:?} has not reported since; it neither counts nor is \
                     replaced until the primary reports again",
                    primary.shard_id, position.clock, position.log_id, primary.node_id
                ),
            };
            state.refused.push(StoredRefusal {
                shard_id: primary.shard_id.clone(),
                kind: PlacementActionKind::CopyReplica as i32,
                reason,
            });
        }
    }

    /// Drop each copy in `stale` on an active node: the shard has its
    /// counted copies, and a copy in another log can never serve again.
    /// A node with an action pending on the shard is left until it ends.
    fn drop_stale_copies(
        state: &mut StoredState,
        primary: &StoredReplica,
        stale: &BTreeSet<String>,
    ) -> Result<(), Status> {
        for node_id in stale {
            let busy = state.actions.iter().any(|action| {
                action.shard_id == primary.shard_id && action.target_node_id == *node_id
            });
            if busy || !Self::active_node(state, node_id) {
                continue;
            }
            let Some(copy) = state
                .replicas
                .get(&replica_key(&primary.shard_id, node_id))
                .cloned()
            else {
                continue;
            };
            Self::push_action(
                state,
                &copy,
                ActionSpec {
                    kind: PlacementActionKind::DropReplica,
                    peer_shard_id: String::new(),
                    peer_source_generation: 0,
                    target_node_id: node_id.clone(),
                    target_generation: copy.generation,
                    reason: "a copy left in another log, replaced",
                    child_slot_ranges: Vec::new(),
                },
            )?;
        }
        Ok(())
    }

    /// Queue a split or a compaction for a shard whose primary is active
    /// and has no copy pending: a rewrite never competes with a copy.
    fn queue_rewrite(
        &self,
        state: &mut StoredState,
        primary: &StoredReplica,
        primary_state: StoredNodeState,
    ) -> Result<(), Status> {
        let copy_pending = state.actions.iter().any(|action| {
            action.shard_id == primary.shard_id
                && action.kind == PlacementActionKind::CopyReplica as i32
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
                    eprintln!("warning: control plane: {reason}");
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

/// How a copy of a shard stands against the shard's primary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::control_plane) enum CopyStanding {
    /// Ready, under the primary's contract, and at a position in the
    /// primary's log: it can serve and catch up.
    Counts,
    /// Under the contract but in a log the primary does not hold, by a
    /// primary report newer than the copy's: an old primary's log after a
    /// promotion, or past where a restart cut the primary's log. It can
    /// neither catch up nor take over.
    Stale,
    /// Under the contract, but no report shows yet where it stands: it
    /// stated no position, or names a log the primary has not reported
    /// since the copy's report (the primary renewed its id after a restart
    /// and the copy read on before the primary reported again).
    Unconfirmed,
    /// Not ready, or another generation, scoring or analysis.
    Unmatched,
}

/// Where `replica` stands against `primary`, both as last reported. The
/// primary always counts; while the primary states no position, every
/// matching copy does.
pub(in crate::control_plane) fn copy_standing(
    primary: &StoredReplica,
    replica: &StoredReplica,
) -> CopyStanding {
    if replica.node_id == primary.node_id {
        return CopyStanding::Counts;
    }
    if replica.shard_id != primary.shard_id
        || !replica.ready
        || replica.generation != primary.generation
        || replica.scoring_fingerprint != primary.scoring_fingerprint
        || replica.analysis_fingerprint != primary.analysis_fingerprint
    {
        return CopyStanding::Unmatched;
    }
    match (&primary.log_position, &replica.log_position) {
        (None, _) => CopyStanding::Counts,
        (Some(_), None) => CopyStanding::Unconfirmed,
        (Some(target), Some(position)) if target.holds(position) => CopyStanding::Counts,
        // Ids only ever join a primary's list, so a primary report written
        // after the copy's names every id the copy can have read from it.
        _ if primary.reported_revision > replica.reported_revision => CopyStanding::Stale,
        _ => CopyStanding::Unconfirmed,
    }
}

/// Whether `replica` counts as a copy of `primary`'s shard
/// ([`CopyStanding::Counts`]).
pub(in crate::control_plane) fn copy_counts(primary: &StoredReplica, replica: &StoredReplica) -> bool {
    copy_standing(primary, replica) == CopyStanding::Counts
}

/// The nodes holding a copy of one shard, by standing; unmatched copies
/// are in none of the sets.
struct Copies {
    counted: BTreeSet<String>,
    stale: BTreeSet<String>,
    unconfirmed: BTreeSet<String>,
}

impl Copies {
    fn of(state: &StoredState, primary: &StoredReplica) -> Self {
        let mut copies = Self {
            counted: BTreeSet::new(),
            stale: BTreeSet::new(),
            unconfirmed: BTreeSet::new(),
        };
        let shard = state.replicas.values().filter(|replica| replica.shard_id == primary.shard_id);
        for replica in shard {
            let set = match copy_standing(primary, replica) {
                CopyStanding::Counts => &mut copies.counted,
                CopyStanding::Stale => &mut copies.stale,
                CopyStanding::Unconfirmed => &mut copies.unconfirmed,
                CopyStanding::Unmatched => continue,
            };
            set.insert(replica.node_id.clone());
        }
        copies
    }
}

/// The replica to promote in place of `primary`: among `candidates`, the
/// one furthest along of those whose log position is in the log and the
/// generation the primary last reported and at least as far, with as many
/// rows. A
/// shard whose primary record is gone, or stated no position, has no
/// replica the plane can show holds its acknowledged writes.
fn caught_up_replica<'a>(
    primary: Option<&StoredReplica>,
    candidates: &[&'a StoredReplica],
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
    let caught_up = |replica: &&&StoredReplica| {
        replica
            .log_position
            .as_ref()
            .is_some_and(|position| position.same_log(target) && position.clock >= target.clock)
            && replica.rows >= primary.rows
    };
    if let Some(best) = candidates.iter().filter(caught_up).max_by_key(|replica| {
        (
            replica.log_position.as_ref().map(|position| position.clock),
            replica.generation,
            std::cmp::Reverse(replica.node_id.clone()),
        )
    }) {
        return Ok(best);
    }
    let positions: Vec<String> = candidates
        .iter()
        .map(|replica| describe_lag(replica, target, primary.rows))
        .collect();
    Err(format!(
        "shard {shard:?} has no primary: the primary on node {:?} last reported log generation \
         {} clock {} with {} rows, and no ready replica on an active node has applied through \
         it ({}); bring node {:?} back, or force a replica with ForcePromoteReplica, which gives \
         up the records it lacks",
        primary.node_id,
        target.wal_generation,
        target.clock,
        primary.rows,
        positions.join("; "),
        primary.node_id
    ))
}

/// One replica's position against the primary's last reported one.
fn describe_lag(replica: &StoredReplica, target: &StoredLogPosition, primary_rows: u64) -> String {
    let node = &replica.node_id;
    match &replica.log_position {
        None => format!("node {node:?} stated no position"),
        Some(position) if !position.same_log(target) => format!(
            "node {node:?} follows log {:?} generation {}, the primary last reported log {:?} \
             generation {}: not comparable",
            position.log_id, position.wal_generation, target.log_id, target.wal_generation
        ),
        Some(position) if position.clock < target.clock => format!(
            "node {node:?} is at clock {}, {} records behind",
            position.clock,
            target.clock - position.clock
        ),
        Some(position) => format!(
            "node {node:?} is at clock {} but holds {} rows, fewer than the primary's {primary_rows}",
            position.clock, replica.rows
        ),
    }
}
