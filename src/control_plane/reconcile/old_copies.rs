//! Copies that no image may go over: those that can have records the primary lacks.
//! The node of such a copy checks the same before an image goes over it
//! ([`crate::control_plane::has_all_of_in_log`]), with what both sides hold then.

use std::collections::BTreeSet;

use super::absent::has_all_of;
use crate::control_plane::state::{StoredLogPosition, StoredReplica, StoredState};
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
/// `copy` stands, as after a restore of the primary from an older image: the copy
/// has records past that end, which the primary lacks, and follows it no more.
/// Logs that name nothing of each other prove nothing here (a log that took more
/// compactions than its name keeps track of is one).
pub(super) fn stands_apart(copy: &StoredReplica, primary: &StoredReplica) -> bool {
    let (Some(copy), Some(primary)) = (confirmed_position(copy), confirmed_position(primary))
    else {
        return false;
    };
    primary.went_on_before(copy)
}

impl DurableControlPlane {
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
    /// the image by the same comparison. A copy that is only not ready, such as one
    /// still catching up, is none of these.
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
            (copy.is_of_an_earlier_primary || copy.keeps_its_rows) && !has_all(copy)
                || stands_apart(copy, primary)
        };
        let copies = state.replicas.values();
        copies
            .filter(|copy| copy.shard_id == primary.shard_id && copy.node_id != primary.node_id)
            .filter(|copy| !copy.removed && can_have_more(copy))
            .filter(|copy| Self::active_node(state, &copy.node_id))
            .map(|copy| copy.node_id.clone())
            .collect()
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
