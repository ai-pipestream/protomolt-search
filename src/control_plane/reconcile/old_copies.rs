//! Copies that no image may go over: those that can have records the primary lacks.
//! The node of such a copy checks the same before an image goes over it
//! ([`crate::control_plane::has_all_of_in_log`]), with what both sides hold then.

use std::collections::BTreeSet;

use super::absent::has_all_of;
use crate::control_plane::state::{
    replica_key, StoredLogPosition, StoredNodeState, StoredReplica, StoredRole, StoredState,
    PRIMARY_HAS_SPOKEN,
};
use crate::control_plane::DurableControlPlane;
use crate::pb::PlacementActionKind;

/// Whether a forced promotion gave up records of `copy`: the copy was the primary
/// it replaced, still stands in that log, and has had no image since. Its tip can
/// show all that a primary has and more, but the more is what the operator gave up,
/// so it neither takes over nor holds a takeover back until an image replaces it.
/// An operator can still force it.
pub(in crate::control_plane) fn holds_given_up_records(
    state: &StoredState,
    copy: &StoredReplica,
) -> bool {
    let Some(position) = copy.log_position.as_ref() else {
        return false;
    };
    let gave_up = |given: &StoredLogPosition| position.names_the_log_of(given);
    copy.is_of_an_earlier_primary
        && state.forced_promotions.iter().any(|forced| {
            forced.shard_id == copy.shard_id
                && forced.replaced_node_id == copy.node_id
                && forced.replaced_position.as_ref().is_some_and(gave_up)
        })
}

/// The primary's last report, when it says something of now: a position stated
/// before a node was lost or signed on again does not.
fn confirmed_position(copy: &StoredReplica) -> Option<&StoredLogPosition> {
    copy.log_position.as_ref().filter(|_| copy.confirmed)
}

/// Whether the confirmed log of `primary` went on from that of `copy` before where
/// `copy` stands, as after a restore of the primary from an older image: the copy has
/// records past that end, which the primary lacks, and follows it no more.
/// Logs that name nothing of each other prove nothing here (a log that took more
/// compactions than its name keeps track of is one).
pub(super) fn stands_apart(copy: &StoredReplica, primary: &StoredReplica) -> bool {
    let (Some(at), Some(of)) = (confirmed_position(copy), confirmed_position(primary)) else {
        return false;
    };
    of.went_on_before(at)
}

/// Whether `copy` stands past the end of the log of `primary`, as after a backup went in
/// that is older than the copy, before anything was written to it. A copy reads only what
/// its primary has, so it can stand there for the plane while the primary's report is the
/// older one. That is over once the primary has spoken since.
pub(super) fn stands_past_the_end(copy: &StoredReplica, primary: &StoredReplica) -> bool {
    let positions = (primary.log_position.as_ref()).zip(copy.log_position.as_ref());
    copy.primary_reports >= PRIMARY_HAS_SPOKEN
        && positions.is_some_and(|(of, at)| of.ends_before(at))
}

/// Whether the log of `primary` can't be read on from where `copy` stands: a compaction, a
/// restore or a backup laid in gave the primary another log. The node of the copy is
/// refused every record then, however long it asks, while the primary can keep the
/// generation that the plane knows (one that took over reports its image's). A copy that
/// states no place in a log shows nothing here.
/// It says so once the primary has reported after the copy did: a copy can stand in a log
/// that the primary has begun since the report that the plane has, by a compaction.
pub(in crate::control_plane) fn is_left_behind(
    copy: &StoredReplica,
    primary: &StoredReplica,
) -> bool {
    copy.primary_reports >= PRIMARY_HAS_SPOKEN && may_be_left_behind(copy, primary)
}

/// [`is_left_behind`] by the reports there are, also when that of `primary` can be the
/// older one. Enough to lay no image over `copy` and to remove no other for it.
fn may_be_left_behind(copy: &StoredReplica, primary: &StoredReplica) -> bool {
    let positions = (primary.log_position.as_ref()).zip(copy.log_position.as_ref());
    positions.is_some_and(|(of, at)| of.has_left_behind(at)) || stands_past_the_end(copy, primary)
}

/// Whether nothing but an older report of `primary` speaks against `copy`: the next ones
/// settle it, and until then it neither gets an image nor loses one that is on its way.
pub(super) fn awaits_its_primary(copy: &StoredReplica, primary: &StoredReplica) -> bool {
    !copy.is_of_an_earlier_primary
        && !copy.keeps_its_rows
        && !is_left_behind(copy, primary)
        && !stands_apart(copy, primary)
}

/// Whether `copy` gets the rows that `primary` takes. One that does not lacks them until
/// an image of the primary goes over it: no search goes to it, and it is none of the
/// copies that the shard is to have. It can still take the shard over.
pub(in crate::control_plane) fn follows(copy: &StoredReplica, primary: &StoredReplica) -> bool {
    !copy.is_of_an_earlier_primary && !is_left_behind(copy, primary)
}

impl DurableControlPlane {
    /// [`follows`] with the primary on record of the copy's shard. The primary itself
    /// does, and so does a copy of a shard without one.
    pub(in crate::control_plane) fn follows_its_primary(
        state: &StoredState,
        copy: &StoredReplica,
    ) -> bool {
        let mut copies = state.replicas.values();
        let primary =
            copies.find(|it| it.shard_id == copy.shard_id && it.role == StoredRole::Primary);
        match primary {
            Some(primary) => follows(copy, primary),
            None => !copy.is_of_an_earlier_primary,
        }
    }

    /// Whether `copy` stands for the rows of its primary when another copy goes: one that
    /// [`may_be_left_behind`] does not.
    pub(in crate::control_plane) fn surely_follows_its_primary(
        state: &StoredState,
        copy: &StoredReplica,
    ) -> bool {
        let primary = Self::primary_on_record(state, &copy.shard_id);
        Self::follows_its_primary(state, copy)
            && !primary.is_some_and(|primary| may_be_left_behind(copy, primary))
    }

    /// The reason that the plan gives for a copy of `primary` on `target`.
    pub(super) fn why_it_gets_a_copy(
        state: &StoredState,
        primary: &StoredReplica,
        primary_state: StoredNodeState,
        target: &str,
    ) -> &'static str {
        let there = state.replicas.get(&replica_key(&primary.shard_id, target));
        let lost_its_log =
            there.is_some_and(|it| !it.is_of_an_earlier_primary && is_left_behind(it, primary));
        match primary_state {
            StoredNodeState::Draining => "graceful drain",
            StoredNodeState::Expired => "replace expired primary",
            StoredNodeState::Active if lost_its_log => {
                "the copy there can't follow the primary's log any more"
            }
            StoredNodeState::Active => "replication deficit",
        }
    }

    /// How many copies of the shard are on their way to nodes that have none of
    /// `copies`: each one fills a place that is short, so no second is planned for it.
    pub(super) fn copies_under_way(
        state: &StoredState,
        primary: &StoredReplica,
        copies: &[String],
    ) -> usize {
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

    /// The active nodes whose copy of the shard can have records that `primary`
    /// lacks. One made before `primary` took over can, unless confirmed positions on
    /// both sides show that `primary` has every record of it (one that is not ready
    /// still states what it holds); so can one in a log that [`stands_apart`] from the
    /// primary's, and one whose node reports that it keeps its rows
    /// (`keeps_its_rows`): it turned the image down, as after a restore of the primary
    /// from a backup, unless confirmed positions now show that the primary has every
    /// record of it (the right backup went in after a wrong one), when the node takes
    /// the image by the same comparison. One that the primary's log has left behind can
    /// too, unless the same positions show that it has none: its node would turn the image
    /// down, and the copy would not be ready to take over from then on. A copy that is only
    /// not ready, such as one still catching up, is none of these.
    pub(super) fn with_records_of_its_own(
        state: &StoredState,
        primary: &StoredReplica,
    ) -> BTreeSet<String> {
        let target = confirmed_position(primary);
        // A copy that took the shard over and wrote no record since, or stands where
        // one did, holds the rows of the log followed then, as far as it was read.
        let has_all_since_its_takeover = |copy: &StoredReplica, target: &StoredLogPosition| {
            let copies = state.replicas.values();
            let followed = crate::control_plane::took_over::needs_of_any(copies, copy);
            followed.is_some_and(|followed| target.has_all_of_in_log(followed, target))
        };
        let has_all = |copy: &StoredReplica| {
            let is_confirmed = confirmed_position(copy).is_some();
            is_confirmed
                && target.is_some_and(|target| {
                    has_all_of(primary, copy, target) || has_all_since_its_takeover(copy, target)
                })
        };
        let can_have_more = |copy: &StoredReplica| {
            let is_apart = copy.is_of_an_earlier_primary
                || copy.keeps_its_rows
                || may_be_left_behind(copy, primary);
            is_apart && !has_all(copy) || stands_apart(copy, primary)
        };
        let copies = state.replicas.values();
        copies
            .filter(|copy| copy.shard_id == primary.shard_id && copy.node_id != primary.node_id)
            .filter(|copy| !copy.removed && can_have_more(copy))
            .filter(|copy| Self::active_node(state, &copy.node_id))
            .map(|copy| copy.node_id.clone())
            .collect()
    }

    /// Those of `own` ([`Self::with_records_of_its_own`]) that do not only
    /// [`awaits_its_primary`].
    pub(super) fn known_to_keep_theirs(
        state: &StoredState,
        primary: &StoredReplica,
        own: &BTreeSet<String>,
    ) -> BTreeSet<String> {
        let copy_on = |id: &String| state.replicas.get(&replica_key(&primary.shard_id, id));
        let is_known =
            |id: &&String| copy_on(id).is_some_and(|copy| !awaits_its_primary(copy, primary));
        own.iter().filter(is_known).cloned().collect()
    }

    /// Call off the copies of `primary`'s shard planned onto `nodes`: their nodes would
    /// turn the image down, and while one is listed it takes the place of a copy that
    /// another node could make.
    pub(super) fn call_off_copies_to(
        state: &mut StoredState,
        primary: &StoredReplica,
        nodes: &BTreeSet<String>,
    ) {
        state.actions.retain(|action| {
            action.kind != PlacementActionKind::CopyReplica as i32
                || action.shard_id != primary.shard_id
                || !nodes.contains(&action.target_node_id)
        });
    }
}
