//! A primary whose files an operator gave up for good (`give-up-copy`).
//!
//! The node reports such a copy as removed while the plan lists no removal of
//! it. The plane's own removals stay listed until they end, and it never lists
//! one of a primary, so a removed primary with none listed is one an operator
//! gave up, and with it the records only it had. The furthest ready replica in
//! its log takes over, and the plan records the promotion as forced, with the
//! records given up.

use crate::control_plane::replaced::stays;
use crate::control_plane::state::{
    StoredForcedPromotion, StoredRefusal, StoredReplica, StoredState,
};
use crate::control_plane::DurableControlPlane;
use crate::pb::PlacementActionKind;

impl DurableControlPlane {
    /// Whether an operator gave up `primary`: it is reported removed, and no
    /// removal of it is listed.
    pub(super) fn given_up(state: &StoredState, primary: &StoredReplica) -> bool {
        primary.removed && stays(state, primary)
    }

    /// Make the furthest of `candidates` in the log `given_up` last reported
    /// the primary, and record what that gave up. With none in that log, the
    /// shard stays without a primary and the refusal names it.
    pub(super) fn take_over_from_given_up(
        state: &mut StoredState,
        given_up: &StoredReplica,
        candidates: &[&StoredReplica],
        now: u64,
    ) {
        let shard_id = given_up.shard_id.clone();
        let Some(best) = furthest_in_log(given_up, candidates) else {
            state.refused.push(StoredRefusal {
                shard_id: shard_id.clone(),
                kind: PlacementActionKind::PromoteReplica as i32,
                reason: no_copy_in_log(given_up, candidates),
            });
            return;
        };
        let forced = StoredForcedPromotion {
            shard_id: shard_id.clone(),
            node_id: best.node_id.clone(),
            replaced_node_id: given_up.node_id.clone(),
            records_given_up: records_given_up(given_up, best),
            replaced_position: given_up.log_position.clone(),
            promoted_position: best.log_position.clone(),
            unix_ms: now,
        };
        eprintln!(
            "warning: control plane: shard {shard_id:?} on node {:?} was given up; node {:?} \
             takes over, records given up: {}",
            given_up.node_id,
            forced.node_id,
            forced
                .records_given_up
                .map_or_else(|| "unknown".to_string(), |count| count.to_string())
        );
        let node_id = forced.node_id.clone();
        state.forced_promotions.push(forced);
        Self::make_primary(state, &shard_id, &node_id);
    }
}

/// Of `candidates` in the log `given_up` last reported, the furthest along, then
/// the one with more rows, then the higher generation and node id. None when
/// `given_up` stated no position.
fn furthest_in_log<'a>(
    given_up: &StoredReplica,
    candidates: &[&'a StoredReplica],
) -> Option<&'a StoredReplica> {
    let target = given_up.log_position.as_ref()?;
    let position_in_log = |copy: &StoredReplica| {
        let position = copy.log_position.as_ref()?;
        position.same_log(target).then_some(position.clock)
    };
    candidates
        .iter()
        .copied()
        .filter_map(|copy| position_in_log(copy).map(|clock| (clock, copy)))
        .max_by_key(|(clock, copy)| (*clock, copy.rows, copy.generation, copy.node_id.clone()))
        .map(|(_, copy)| copy)
}

/// The records `given_up` last reported that `promoted` has not applied.
fn records_given_up(given_up: &StoredReplica, promoted: &StoredReplica) -> Option<u64> {
    let (from, to) = (
        given_up.log_position.as_ref()?,
        promoted.log_position.as_ref()?,
    );
    from.same_log(to)
        .then(|| from.clock.saturating_sub(to.clock))
}

fn no_copy_in_log(given_up: &StoredReplica, candidates: &[&StoredReplica]) -> String {
    let shard_id = &given_up.shard_id;
    let Some(target) = &given_up.log_position else {
        return format!(
            "shard {shard_id:?}: its primary on node {:?} was given up and had stated no log \
             position, so no replica can be shown to follow it; force one with \
             ForcePromoteReplica",
            given_up.node_id
        );
    };
    let nodes: Vec<&str> = candidates
        .iter()
        .map(|copy| copy.node_id.as_str())
        .collect();
    format!(
        "shard {shard_id:?}: its primary on node {:?} was given up, and no ready replica follows \
         its log {:?} generation {} (ready replicas on: {}); force one with ForcePromoteReplica",
        given_up.node_id,
        target.log_id,
        target.wal_generation,
        nodes.join(", ")
    )
}
