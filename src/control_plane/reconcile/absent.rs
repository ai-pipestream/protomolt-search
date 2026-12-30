//! Copies on expired nodes that reported further than the copy the plane
//! would promote.

use crate::control_plane::state::{
    StoredLogPosition, StoredNodeState, StoredReplica, StoredRole, StoredState,
};

/// Whether `copy` can hold the shard back from a node that has expired: a
/// ready replica that its node reported since it registered last, neither
/// removed nor given up.
fn can_hold_back(state: &StoredState, copy: &StoredReplica, shard_id: &str) -> bool {
    let expired = state
        .nodes
        .get(&copy.node_id)
        .is_some_and(|node| node.state == StoredNodeState::Expired);
    copy.shard_id == shard_id
        && copy.role == StoredRole::Replica
        && copy.is_sure()
        && !copy.removed
        && !copy.given_up
        && expired
}

/// `chosen` unless a ready copy on an expired node reported every record of
/// the primary's last report and more than `chosen` has. Its node can come
/// back with records that the primary confirmed and no copy on an active node
/// holds, so the plane promotes none: the refusal names the copy, the rows at
/// stake as far as the plane knows, and when its node expired. Once that node
/// registers and reports again its copy is a candidate like the others, and
/// the furthest one takes over without an operator. A copy in a log that the
/// primary's report does not place through it never holds the shard back, nor
/// does one that only has as much as `chosen`.
pub(super) fn unless_held_back<'a>(
    state: &StoredState,
    primary: Option<&StoredReplica>,
    chosen: Result<&'a StoredReplica, String>,
) -> Result<&'a StoredReplica, String> {
    let chosen = chosen?;
    let Some((primary, target)) = primary.and_then(|it| Some((it, it.log_position.as_ref()?)))
    else {
        return Ok(chosen);
    };
    let shard = &chosen.shard_id;
    let all_of = |one: &StoredReplica, other: &StoredReplica| has_all_of(one, other, target);
    let further = |copy: &&StoredReplica| {
        copy.log_position.as_ref().is_some_and(|position| {
            position.with_lineage_of(target).has_all_of(target)
                && all_of(copy, chosen)
                && !all_of(chosen, copy)
        })
    };
    let copies = state.replicas.values();
    let copies = copies.filter(|it| can_hold_back(state, it, shard));
    let held: Vec<&StoredReplica> = copies.filter(further).collect();
    if held.is_empty() {
        return Ok(chosen);
    }
    let described: Vec<String> = held
        .iter()
        .map(|copy| describe(state, copy, chosen))
        .collect();
    Err(format!(
        "shard {shard:?} has no primary: the copy on node {:?} has every record the primary on \
         node {:?} last reported, but {}; the plane waits for that node to come back and report, \
         or force one with ForcePromoteReplica, which gives up those records",
        chosen.node_id,
        primary.node_id,
        described.join("; ")
    ))
}

/// Where `copy` stands past `chosen`, and since when its node is gone.
fn describe(state: &StoredState, copy: &StoredReplica, chosen: &StoredReplica) -> String {
    let expired = state.nodes.get(&copy.node_id).map(|it| it.expires_unix_ms);
    let records = match (&copy.log_position, &chosen.log_position) {
        (Some(one), Some(other)) if one.same_clocks(other) => {
            format!("{} records", one.clock.saturating_sub(other.clock))
        }
        _ => "records in another log".to_string(),
    };
    format!(
        "the copy on node {:?}, expired at unix ms {}, reported {records} and {} rows past it \
         ({} rows against {})",
        copy.node_id,
        expired.unwrap_or_default(),
        copy.rows.saturating_sub(chosen.rows),
        copy.rows,
        chosen.rows
    )
}

/// Whether the copy `one` has every record that `other` has. A copy in the
/// log of the primary's last report `target` has that log's earlier
/// identities, so one that stands in such an identity compares with it.
pub(super) fn has_all_of(
    one: &StoredReplica,
    other: &StoredReplica,
    target: &StoredLogPosition,
) -> bool {
    match (&one.log_position, &other.log_position) {
        (Some(one), Some(other)) => {
            (one.with_lineage_of(target)).has_all_of(&other.with_lineage_of(target))
        }
        _ => false,
    }
}
