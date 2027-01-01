//! Copies that the plane cannot choose now but that reported further than the
//! copy it would promote.

use crate::control_plane::state::{
    StoredLogPosition, StoredNodeState, StoredReplica, StoredRole, StoredState,
};

/// Whether `copy` of `shard_id` can hold the shard back: a ready replica,
/// neither removed nor given up, whatever its node's state. The plane keeps
/// its last report when its node expires or signs on again, so that report
/// still says what the copy had.
fn can_hold_back(copy: &StoredReplica, shard_id: &str) -> bool {
    copy.shard_id == shard_id
        && copy.role == StoredRole::Replica
        && copy.ready
        && !copy.removed
        && !copy.given_up
}

/// `chosen` unless a ready copy that the plane could not choose reported every
/// record of the primary's last report and more than `chosen` has: more records, or as
/// many and more past them (`StoredReplica::past_its_place`). Its node expired, signed on again without a
/// report since, or is being emptied. Such a copy can hold records or rows that the
/// primary confirmed and `chosen` lacks.
///
/// When one of them has all that the others have, and is on a node being emptied that
/// has reported it since it signed on, that one takes over: it is there, and the
/// emptying moves the shard on afterwards.
/// Otherwise the plane promotes none, and the refusal names each copy, the
/// records and rows at stake as far as the plane knows, and why it cannot be
/// chosen now. Once its node reports it as a candidate, the furthest copy takes over
/// without an operator. A copy in a log that the primary's report does not
/// place through it never holds the shard back, nor does one that only has as
/// much as `chosen`.
pub(super) fn unless_held_back<'a>(
    state: &'a StoredState,
    primary: Option<&StoredReplica>,
    chosen: Result<&'a StoredReplica, String>,
) -> Result<&'a StoredReplica, String> {
    let chosen = chosen?;
    let Some((primary, target)) = primary.and_then(|it| Some((it, it.log_position.as_ref()?)))
    else {
        return Ok(chosen);
    };
    let shard = &chosen.shard_id;
    // What is past a place compares only between copies at the same place.
    let all_of = |one: &StoredReplica, other: &StoredReplica| {
        let same_place = || has_all_of(other, one, target);
        has_all_of(one, other, target)
            && (one.past_its_place() >= other.past_its_place() || !same_place())
    };
    let further = |copy: &&StoredReplica| {
        copy.log_position.as_ref().is_some_and(|position| {
            position.with_lineage_of(target).has_all_of(target)
                && all_of(copy, chosen)
                && !all_of(chosen, copy)
                && !has_all_since_a_takeover(state, chosen, copy, primary, target)
        })
    };
    let copies = state.replicas.values();
    // A copy of another shard of the same name is never placed in the log of the
    // primary, so `further` leaves it out. One without a name may be a real copy
    // (made by a node of a version before the names) and holds the takeover back.
    let copies = copies
        .filter(|it| can_hold_back(it, shard))
        .filter(|it| !super::old_copies::holds_given_up_records(state, it));
    let held: Vec<&'a StoredReplica> = copies.filter(further).collect();
    if held.is_empty() {
        return Ok(chosen);
    }
    let can_take_over = |copy: &&&'a StoredReplica| {
        let has_rows = copy.log_position.as_ref().is_some_and(|position| {
            copy.rows >= primary.rows || position.can_have_fewer_rows(target)
        });
        is_emptied(state, copy)
            && copy.is_sure()
            && has_rows
            && held.iter().all(|other| all_of(copy, other))
    };
    if let Some(copy) = held.iter().find(can_take_over) {
        return Ok(copy);
    }
    let described: Vec<String> = held
        .iter()
        .map(|copy| describe(state, copy, chosen))
        .collect();
    Err(format!(
        "shard {shard:?} has no primary: the copy on node {:?} has every record the primary on \
         node {:?} last reported, but {}; the plane waits for a report that makes the further \
         copy a candidate, or force one with ForcePromoteReplica, which gives up what it has more",
        chosen.node_id,
        primary.node_id,
        described.join("; ")
    ))
}

/// Whether `chosen` has every row of `copy` by a takeover proof (`took_over`):
/// `copy` took the shard over and wrote no record since, or stands where a copy
/// did, and `chosen` has the log followed then as far as it was read; or the
/// primary did so, `chosen` has what that one followed, and `copy` has no record
/// past the primary's last report.
fn has_all_since_a_takeover(
    state: &StoredState,
    chosen: &StoredReplica,
    copy: &StoredReplica,
    primary: &StoredReplica,
    target: &StoredLogPosition,
) -> bool {
    use crate::control_plane::took_over::{needs, needs_of_any};
    let Some(position) = chosen.log_position.as_ref() else {
        return false;
    };
    let has = |followed: &StoredLogPosition| position.has_all_of_in_log(followed, target);
    let within_the_primary =
        (copy.log_position.as_ref()).is_some_and(|it| target.has_all_of_in_log(it, target));
    needs_of_any(state.replicas.values(), copy).is_some_and(has)
        || within_the_primary && needs(primary).is_some_and(has)
}

/// Whether the node of `copy` is being emptied.
fn is_emptied(state: &StoredState, copy: &StoredReplica) -> bool {
    let node = state.nodes.get(&copy.node_id);
    node.is_some_and(|node| node.state == StoredNodeState::Draining)
}

/// Where `copy` stands past `chosen`, and why the plane cannot choose it now.
fn describe(state: &StoredState, copy: &StoredReplica, chosen: &StoredReplica) -> String {
    let node = state.nodes.get(&copy.node_id);
    let why = match node.map(|it| (it.state, it.expires_unix_ms)) {
        Some((StoredNodeState::Expired, at)) => format!("expired at unix ms {at}"),
        _ if !copy.confirmed => "signed on again and not reported since".to_string(),
        Some((StoredNodeState::Draining, _)) => "on a node being emptied".to_string(),
        Some((StoredNodeState::Active, _)) => "not a candidate now".to_string(),
        None => "on a node the plane no longer has".to_string(),
    };
    let records = match (&copy.log_position, &chosen.log_position) {
        (Some(one), Some(other)) if one.same_clocks(other) && one.clock == other.clock => {
            return format!(
                "the copy on node {:?}, {why}, reported as many records and {} past them",
                copy.node_id,
                more_past(copy, chosen)
            );
        }
        (Some(one), Some(other)) if one.same_clocks(other) => {
            format!("{} records", one.clock.saturating_sub(other.clock))
        }
        _ => "records in another log".to_string(),
    };
    format!(
        "the copy on node {:?}, {why}, reported {records} and {} rows past it ({} rows against {})",
        copy.node_id,
        copy.rows.saturating_sub(chosen.rows),
        copy.rows,
        chosen.rows
    )
}

/// What `copy` has more of than `chosen` past the same place.
fn more_past(copy: &StoredReplica, chosen: &StoredReplica) -> String {
    let rows = (copy.rows_past_position).saturating_sub(chosen.rows_past_position);
    let parts = (copy.parts_past_position).saturating_sub(chosen.parts_past_position);
    match rows {
        0 => format!("{parts} more documents, vectors and deletes"),
        rows => format!("{rows} more whole rows"),
    }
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
        // A copy with no row, in a log that names no record, lacks nothing.
        (Some(_), Some(it)) if it.names_no_record() && other.rows == 0 => true,
        (Some(one), Some(other)) => one.has_all_of_in_log(other, target),
        _ => false,
    }
}
