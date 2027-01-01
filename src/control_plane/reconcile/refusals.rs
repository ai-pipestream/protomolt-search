//! What the plan says of a shard for which nothing can be planned.

use std::collections::BTreeSet;

use crate::control_plane::state::{
    replica_key, StoredLogPosition, StoredNodeState, StoredRefusal, StoredReplica, StoredRole,
    StoredState,
};
use crate::control_plane::DurableControlPlane;
use crate::pb::PlacementActionKind;

impl DurableControlPlane {
    /// What the plan says of a shard whose primary is closed on a node that
    /// holds a lease.
    pub(super) fn waits_for_its_primary(
        state: &StoredState,
        shard_id: &str,
    ) -> Option<StoredRefusal> {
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

    /// What the plan says when no node can take the copy that `primary` needs.
    pub(super) fn no_target(
        state: &StoredState,
        primary: &StoredReplica,
        kept: &BTreeSet<String>,
        own: &BTreeSet<String>,
    ) -> Option<StoredRefusal> {
        let shard_id = &primary.shard_id;
        let node = state.nodes.get(&primary.node_id)?;
        let mut reason = match node.state {
            StoredNodeState::Draining => format!(
                "node {:?} cannot be emptied: it serves shard {shard_id:?}, and no other active \
                 node is there to take a copy",
                primary.node_id
            ),
            _ if kept.is_empty() && own.is_empty() => return None,
            _ => format!(
                "shard {shard_id:?} has too few copies, and no other active node is there to \
                 take one"
            ),
        };
        for node_id in kept {
            let copy = state.replicas.get(&replica_key(shard_id, node_id))?;
            reason += &match copy.is_closed() {
                true => format!("; its copy on node {node_id:?} is closed ({})", copy.closed),
                false if copy.begins_unlike(primary) => {
                    format!("; the one on node {node_id:?} has rows of another shard")
                }
                false if copy.is_of_an_earlier_primary => format!(
                    "; the one on node {node_id:?} is in its configuration and was made before \
                     the primary took over, so it lacks the rows taken since and takes no image; \
                     another active node can take the copy that the shard lacks"
                ),
                false => format!("; the one on node {node_id:?} is in its configuration"),
            };
        }
        let has_its_own_line = |id: &String| {
            let copy = state.replicas.get(&replica_key(shard_id, id));
            copy.is_some_and(|copy| is_named_as_left_behind(copy, primary))
        };
        for node_id in own.iter().filter(|id| !kept.contains(*id)) {
            if !has_its_own_line(node_id) {
                reason += &Self::spared_copy(state, primary, node_id)?;
            }
        }
        Some(StoredRefusal {
            shard_id: shard_id.clone(),
            kind: PlacementActionKind::CopyReplica as i32,
            reason,
        })
    }
}

impl DurableControlPlane {
    /// Name each copy in `own` whose node keeps its rows, while the copy that the shard
    /// lacks goes to `target`, or while the shard has its copies on other nodes (`None`):
    /// the operator frees its node with the command.
    pub(super) fn name_turned_down(
        state: &mut StoredState,
        primary: &StoredReplica,
        own: &BTreeSet<String>,
        target: Option<&str>,
    ) {
        let shard_id = &primary.shard_id;
        let turned_down = |id: &&String| {
            let copy = state.replicas.get(&replica_key(shard_id, id));
            copy.is_some_and(|copy| copy.keeps_its_rows)
        };
        let named: Vec<String> = (own.iter().filter(turned_down))
            .filter_map(|id| Self::spared_copy(state, primary, id))
            .collect();
        if named.is_empty() {
            return;
        }
        state.refused.push(StoredRefusal {
            shard_id: shard_id.clone(),
            kind: PlacementActionKind::CopyReplica as i32,
            reason: match target {
                Some(target) => format!(
                    "shard {shard_id:?} gets the copy that it lacks on node {target:?}{}",
                    named.concat()
                ),
                None => format!(
                    "shard {shard_id:?} has its copies on other nodes{}",
                    named.concat()
                ),
            },
        });
    }

    /// How far the copy is known to lack the records that the shard's primary last
    /// reported, or that this can't be told.
    pub(in crate::control_plane) fn known_to_lack(
        state: &StoredState,
        copy: &StoredReplica,
    ) -> String {
        let primary = Self::primary_on_record(state, &copy.shard_id);
        let target = primary.and_then(|it| Some((it.log_position.as_ref()?, it.rows)));
        let lag = target.map(|(target, rows)| describe_lag(copy, target, rows));
        let unknown = || {
            format!(
                "what node {:?} lacks can't be told: no position of a primary is on record",
                copy.node_id
            )
        };
        lag.unwrap_or_else(unknown)
    }

    /// What the plan says of `primary` while it is there and is not ready: no route leads
    /// to it, whatever rows it takes.
    fn leads_unready(state: &StoredState, primary: &StoredReplica) -> Option<String> {
        let is_there = Self::holds_a_lease(state, &primary.node_id);
        (is_there && !primary.removed && !primary.ready).then(|| {
            format!(
                "the primary of shard {:?} on node {:?} is not ready: searches go on by the route \
                 from before, which can lack its rows, until its node reports it ready, as after \
                 a start that builds the word index again. If that does not come, no ready copy \
                 can take its place: stop that node, and bring back a node with a ready copy",
                primary.shard_id, primary.node_id
            )
        })
    }

    /// No copy takes over the shard: `reason` says why no ready one does, when there is
    /// one. Name with it each copy that keeps its rows, which only an operator can have
    /// lead, and how far it is known to lack the primary's records. Nothing while a
    /// primary serves.
    pub(super) fn name_kept_copies(
        state: &mut StoredState,
        shard_id: &str,
        reason: Option<String>,
    ) {
        let primary = Self::primary_on_record(state, shard_id);
        if primary.is_some_and(|it| it.ready && Self::holds_a_lease(state, &it.node_id)) {
            return;
        }
        let copies = state.replicas.values();
        let kept: Vec<String> = copies
            .filter(|it| it.shard_id == shard_id && it.role == StoredRole::Replica)
            .filter(|it| it.keeps_its_rows && Self::why_it_cannot_lead(state, it).is_none())
            .map(|it| Self::known_to_lack(state, it))
            .collect();
        let named = (!kept.is_empty()).then(|| {
            format!(
                "a copy that keeps rows of its own is not ready and takes over only by \
                 ForcePromoteReplica, which gives up the records it lacks ({})",
                kept.join("; ")
            )
        });
        let reason = reason.or_else(|| Self::leads_unready(state, primary?));
        let reason = match (reason, named) {
            (None, None) => return,
            (Some(reason), None) => reason,
            (Some(reason), Some(named)) => format!("{reason}; {named}"),
            (None, Some(named)) => {
                format!("shard {shard_id:?} has no serving primary, and no ready copy: {named}")
            }
        };
        state.refused.push(StoredRefusal {
            shard_id: shard_id.to_string(),
            kind: PlacementActionKind::PromoteReplica as i32,
            reason,
        });
    }

    /// Name each copy that can't follow the log of `primary` any more and gets no image of
    /// it now, in a line of its own: it stays as it is, and its node only logs that it is
    /// refused.
    pub(super) fn name_left_behind(state: &mut StoredState, primary: &StoredReplica) {
        let shard_id = &primary.shard_id;
        let own = Self::with_records_of_its_own(state, primary);
        let gets_an_image = |copy: &StoredReplica| {
            state.actions.iter().any(|action| {
                action.kind == PlacementActionKind::CopyReplica as i32
                    && action.shard_id == *shard_id
                    && action.target_node_id == copy.node_id
            })
        };
        let of_shard = state
            .replicas
            .values()
            .filter(|it| it.shard_id == *shard_id);
        let named: Vec<StoredRefusal> = of_shard
            .filter(|it| is_named_as_left_behind(it, primary) && !gets_an_image(it))
            .map(|copy| {
                let node_id = &copy.node_id;
                let spared = own.contains(node_id);
                let spared = spared.then(|| Self::spared_copy(state, primary, node_id));
                let way_out = spared.flatten().unwrap_or_default();
                StoredRefusal {
                    shard_id: shard_id.clone(),
                    kind: PlacementActionKind::CopyReplica as i32,
                    reason: format!(
                        "the copy of shard {shard_id:?} on node {:?} can't follow the log of its \
                         primary on node {:?} any more, as after a compaction, a restore or a \
                         backup laid in there, and gets no image of it now: it keeps its {} rows, \
                         no search goes to it, and it counts as none of the shard's copies{way_out}",
                        node_id,
                        primary.node_id,
                        copy.rows.saturating_sub(copy.tombstones),
                    ),
                }
            })
            .collect();
        state.refused.extend(named);
    }

    /// How the plan names the copy on `node_id` that no image replaces, because it can
    /// have records that `primary` lacks, and the command that frees its node.
    pub(super) fn spared_copy(
        state: &StoredState,
        primary: &StoredReplica,
        node_id: &str,
    ) -> Option<String> {
        let shard_id = &primary.shard_id;
        let copy = state.replicas.get(&replica_key(shard_id, node_id))?;
        let how = match () {
            () if copy.is_of_an_earlier_primary => "was made before the primary took over",
            () if super::old_copies::stands_apart(copy, primary) => {
                "stands past where the primary's log went on from its own, as after a restore \
                 of the primary from an older image,"
            }
            () if super::old_copies::stands_past_the_end(copy, primary) => {
                "stands past the end of the primary's log, as after a restore of the primary \
                 from an older image,"
            }
            () if !copy.keeps_its_rows => {
                "stands in a log that the primary's does not place, as after a restore of the \
                 primary from a backup,"
            }
            () => {
                "was turned down by its node, whose log the primary's does not name, as after \
                 a restore of the primary from a backup,"
            }
        };
        Some(format!(
            "; the one on node {node_id:?} {how} and can have records that the primary lacks, \
             so no image replaces it: if they are not needed, move its files away and run \
             `pipestream-search give-up-copy --data-dir=DIR --collection={} --shard={shard_id}` \
             on node {node_id:?}, with its data directory",
            state.collection
        ))
    }
}

/// Whether the plan has a line of its own for `copy` while it gets no image
/// ([`DurableControlPlane::name_left_behind`]). One made before the primary took over is
/// not one that this log left behind. One that is not ready, as while it is made or once
/// it is removed, has no rows that anyone could count on.
fn is_named_as_left_behind(copy: &StoredReplica, primary: &StoredReplica) -> bool {
    copy.ready && !copy.is_of_an_earlier_primary && super::old_copies::is_left_behind(copy, primary)
}

/// Why no copy of `shard` can take over from `primary`, whose last reported
/// position is `target`: where each candidate stands, and the way out.
pub(super) fn none_caught_up(
    shard: &str,
    primary: &StoredReplica,
    target: &StoredLogPosition,
    candidates: &[&StoredReplica],
) -> String {
    let positions: Vec<String> = candidates
        .iter()
        .map(|replica| describe_lag(replica, target, primary.rows))
        .collect();
    // A copy the plan made primary while its removal was queued may be gone.
    let way_out = match primary.removed {
        true => format!(
            "node {:?} has removed that copy, so only ForcePromoteReplica, which gives up the \
             records the replica lacks, can choose one",
            primary.node_id
        ),
        false => format!(
            "bring node {:?} back, or force a replica with ForcePromoteReplica, which gives up \
             the records it lacks",
            primary.node_id
        ),
    };
    format!(
        "shard {shard:?} has no primary: the primary on node {:?} last reported log generation \
         {} clock {} with {} rows, and no ready replica on an active node has applied through \
         it ({}); {way_out}",
        primary.node_id,
        target.wal_generation,
        target.clock,
        primary.rows,
        positions.join("; "),
    )
}

/// One replica's position against the primary's last reported one.
pub(super) fn describe_lag(
    replica: &StoredReplica,
    target: &StoredLogPosition,
    primary_rows: u64,
) -> String {
    let node = &replica.node_id;
    let compacted = |position| Some((position, target.compaction_of(position)?));
    if let Some((position, from)) = replica.log_position.as_ref().and_then(compacted) {
        return format!(
            "node {node:?} is at clock {} of the log before the primary's compaction, {} records \
             before its end, and lacks what the primary wrote in {} records after it",
            position.clock,
            from.end_clock.saturating_sub(position.clock),
            target.clock.saturating_sub(from.clock)
        );
    }
    let parted = |position| Some((position, target.parted_from(position)?));
    if let Some((position, end)) = replica.log_position.as_ref().and_then(parted) {
        return format!(
            "node {node:?} stands at record {} of log {:?}, {} past record {end}, where the \
             primary's log went on from it, and lacks what the primary wrote in the {} records \
             after that, up to its last report",
            position.clock,
            position.log_id,
            position.clock - end,
            target.clock.saturating_sub(end)
        );
    }
    match &replica.log_position {
        None => format!("node {node:?} stated no position"),
        Some(position) if !position.same_clocks(target) => format!(
            "node {node:?} follows log {:?} generation {}, the primary last reported log {:?} \
             generation {}: not comparable",
            position.log_id, position.wal_generation, target.log_id, target.wal_generation
        ),
        Some(position) if position.clock < target.clock => format!(
            "node {node:?} is at clock {}, {} records behind",
            position.clock,
            target.clock - position.clock
        ),
        Some(position) if replica.rows >= primary_rows => format!(
            "node {node:?} is at clock {}, as far as the primary last reported",
            position.clock
        ),
        Some(position) => format!(
            "node {node:?} is at clock {} but holds {} rows, fewer than the primary's {primary_rows}",
            position.clock, replica.rows
        ),
    }
}
