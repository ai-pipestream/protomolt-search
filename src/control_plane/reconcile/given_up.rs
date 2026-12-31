//! A primary whose files an operator gave up for good (`give-up-copy`).
//!
//! The node reports such a copy as removed and given up (`given_up`), which a
//! removal the plane asked for never sets, and with it the records only it had.
//! While a copy on record that is not removed has all that the primary last
//! reported, the plane waits for it by name. Otherwise the furthest ready
//! replica in its log takes over, and the plan records the promotion as forced,
//! with the records given up.

use crate::control_plane::state::{
    StoredForcedPromotion, StoredRefusal, StoredReplica, StoredState,
};
use crate::control_plane::DurableControlPlane;
use crate::pb::PlacementActionKind;

impl DurableControlPlane {
    /// Whether an operator gave up `primary`, as its node reported.
    pub(super) fn given_up(primary: &StoredReplica) -> bool {
        primary.removed && primary.given_up
    }

    /// Make the furthest of `candidates` in the log `given_up` last reported
    /// the primary, and record what that gave up. With none in that log, the
    /// shard stays without a primary and the refusal names it. `why_not` is why
    /// no candidate was shown to hold every write; it is the refusal when a
    /// ready candidate has all that `given_up` reported (copies in logs that do
    /// not compare), as it names each of them.
    pub(super) fn take_over_from_given_up(
        state: &mut StoredState,
        given_up: &StoredReplica,
        candidates: &[&StoredReplica],
        now: u64,
        why_not: String,
    ) {
        let shard_id = given_up.shard_id.clone();
        if let Some(complete) = complete_copy(state, given_up) {
            let is_ready = candidates.iter().any(|it| it.node_id == complete);
            let is_emptied = state.nodes.get(&complete).is_some_and(|node| {
                node.state == crate::control_plane::state::StoredNodeState::Draining
            });
            let reason = match (is_ready, is_emptied) {
                (true, _) => why_not,
                // A node that is emptied takes no primary, and no force.
                (false, true) => format!(
                    "shard {shard_id:?}: its primary on node {:?} was given up, and only the \
                     copy on node {complete:?} has all that it last reported, but node \
                     {complete:?} is being emptied and takes no primary; restart its agent, which \
                     registers it as active again, or force another copy with ForcePromoteReplica",
                    given_up.node_id
                ),
                (false, false) => format!(
                    "shard {shard_id:?}: its primary on node {:?} was given up, and the copy on \
                     node {complete:?} has all that it last reported; the plane waits for that \
                     copy, or force one with ForcePromoteReplica",
                    given_up.node_id
                ),
            };
            state.refused.push(StoredRefusal {
                shard_id: shard_id.clone(),
                kind: PlacementActionKind::PromoteReplica as i32,
                reason,
            });
            return;
        }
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

/// The node of a copy on record, not removed, with all that `given_up` last
/// reported: it can be away or not ready yet, and it loses nothing.
fn complete_copy(state: &StoredState, given_up: &StoredReplica) -> Option<String> {
    let target = given_up.log_position.as_ref()?;
    let complete = |copy: &&StoredReplica| {
        copy.shard_id == given_up.shard_id
            && copy.node_id != given_up.node_id
            && !copy.removed
            && copy.log_position.as_ref().is_some_and(|it| {
                // A compaction drops the rows deleted before it.
                let has_rows = copy.rows >= given_up.rows || it.can_have_fewer_rows(target);
                it.has_all_of(target) && has_rows
            })
    };
    let mut copies = state.replicas.values().filter(complete);
    copies.next().map(|copy| copy.node_id.clone())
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
        position.same_clocks(target).then_some(position.clock)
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
    from.same_clocks(to)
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
