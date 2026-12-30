//! Ready copies that the primary's last report does not place.

use crate::control_plane::state::{StoredLogPosition, StoredReplica};

/// A refusal when a copy stands where the plane cannot place it against the
/// primary's last report `target`: neither behind it nor through it. Such a
/// copy may hold records that the primary confirmed and the others lack, so
/// the plane chooses none over it. A copy that states no position is left out,
/// as before. The refusal says where each of them stands.
pub(super) fn unplaced_copies(
    shard: &str,
    primary: &StoredReplica,
    target: &StoredLogPosition,
    candidates: &[&StoredReplica],
) -> Option<String> {
    let unplaced = |copy: &&&StoredReplica| {
        copy.log_position.as_ref().is_some_and(|position| {
            let position = position.with_lineage_of(target);
            !position.has_all_of(target) && !target.has_all_of(&position)
        })
    };
    let copies: Vec<&&StoredReplica> = candidates.iter().filter(unplaced).collect();
    let nodes: Vec<&str> = copies.iter().map(|copy| copy.node_id.as_str()).collect();
    let positions: Vec<String> = (copies.iter())
        .map(|copy| super::placement::describe_lag(copy, target, primary.rows))
        .collect();
    (!nodes.is_empty()).then(|| {
        format!(
            "shard {shard:?} has no primary: the ready copies on nodes {nodes:?} stand in a log \
             that the last report of the primary on node {:?} does not place ({}), so they may \
             hold records it confirmed that the others lack; the plane waits for a report that \
             places them, or force one with ForcePromoteReplica",
            primary.node_id,
            positions.join("; ")
        )
    })
}
