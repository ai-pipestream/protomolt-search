//! The proof, kept when a copy takes a shard over, that the new primary holds no
//! row beyond the log it followed: so a copy that has that log, as far as the new
//! primary had read it, holds every row of a primary lost before its first client
//! record.
//!
//! The node says only what its own files show: since which clock of its own log no
//! record changed the shard (`LogPosition.quiet_since`). That clock alone does not
//! say what the log held before it. The plane knows that at one moment only, the
//! first report of the new primary: the copy followed the log of the primary before,
//! up to a place the plane had confirmed, held no row of its own (it was not of an
//! earlier primary, kept no rows of its own, stood in no log apart), and names in
//! that report the end of the followed log that it took in. Without each part, or
//! from a plane that never saw that report, nothing is kept, and the shard waits as
//! before.

use serde::{Deserialize, Serialize};

use super::log_position::StoredLogPosition;
use super::state::StoredReplica;

/// Where a primary took its shard over (`StoredReplica::took_over`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredTakeover {
    /// The log of the new primary, and its clock where it took the followed one in.
    pub(super) log_id: String,
    pub(super) wal_generation: u64,
    pub(super) clock: u64,
    /// The log it followed, at the end it named in its first report as primary,
    /// with the identities and the origin that log had where the copy stood.
    pub(super) followed: StoredLogPosition,
}

/// What a report of a copy at `position` keeps of the proof: the one held before
/// while the log is the same, or one made now from the first report of a copy that
/// leads in a log of its own. The proof does not need the plane to hold it the
/// primary still: a copy that took over and lost the lead holds as much.
pub(super) fn after_report(
    held: Option<&StoredReplica>,
    position: Option<&StoredLogPosition>,
) -> Option<StoredTakeover> {
    let (held, position) = (held?, position?);
    let kept = held.took_over.as_ref();
    if let Some(kept) = kept.filter(|kept| in_the_log_of(kept, position)) {
        return Some(kept.clone());
    }
    if !held_no_row_of_its_own(held) {
        return None;
    }
    let followed = held.log_position.as_ref()?;
    // A compaction names the log it was made from, and a log that went on after a
    // restart its identities before: the copy kept its own log, under any of
    // those names, and took nothing over.
    let from = position.made_from.as_ref();
    let named = |log_id: &str| log_id == followed.log_id;
    let compacted = from.is_some_and(|from| {
        named(&from.log_id) && from.wal_generation == followed.wal_generation
            || from.earlier.iter().any(|it| named(&it.log_id))
    }) || position.earlier.iter().any(|it| named(&it.log_id));
    // A log that a compaction made is quiet only where the log before was: one
    // whose source was not quiet is no takeover, whatever it names.
    let loud_source = from.is_some_and(|from| from.quiet_since.is_none());
    let is_new_log = !followed.same_log(position) && !compacted && !loud_source;
    let clock = position.quiet_since.filter(|_| is_new_log)?;
    let end = (position.took_in.iter())
        .find(|log| log.log_id == followed.log_id)
        .map(|log| log.end_clock)
        .filter(|end| *end >= followed.clock)?;
    Some(StoredTakeover {
        log_id: position.log_id.clone(),
        wal_generation: position.wal_generation,
        clock,
        followed: StoredLogPosition {
            clock: end,
            ..followed.clone()
        },
    })
}

/// Whether the copy held only the rows of the log it followed, and none past the
/// place it stated there: a round of its catch-up cut off before the place was
/// noted leaves records past it (`StoredReplica::past_its_place`), which a copy at
/// that place lacks.
fn held_no_row_of_its_own(held: &StoredReplica) -> bool {
    held.confirmed
        && !held.is_of_an_earlier_primary
        && !held.keeps_its_rows
        && held.past_its_place() == (0, 0)
}

/// Whether `position` is in the log where the takeover was: that log, or one a
/// compaction made from it.
fn in_the_log_of(kept: &StoredTakeover, position: &StoredLogPosition) -> bool {
    let same =
        |log_id: &str, generation| log_id == kept.log_id && generation == kept.wal_generation;
    same(&position.log_id, position.wal_generation)
        || (position.made_from.as_ref()).is_some_and(|from| same(&from.log_id, from.wal_generation))
}

/// Whether `primary` holds no record that changes the shard since it took over, as
/// its last report showed: in the log of the takeover at that clock, or in a log a
/// compaction made from that one then, with no record since.
fn still_as_it_took_over(primary: &StoredReplica, kept: &StoredTakeover) -> bool {
    let Some(position) = primary.log_position.as_ref() else {
        return false;
    };
    if position.log_id == kept.log_id && position.wal_generation == kept.wal_generation {
        return position.quiet_since == Some(kept.clock);
    }
    let from = position.made_from.as_ref();
    let compacted = from.is_some_and(|from| {
        from.log_id == kept.log_id
            && from.wal_generation == kept.wal_generation
            && from.quiet_since == Some(kept.clock)
    });
    compacted && position.quiet_since.is_some()
}

/// The position in a followed log that holds every row of `copy`, by a proof the
/// plane keeps of any copy of its shard among `copies`: `copy` took over and wrote
/// no record since (`needs`), or it stands in the log of another copy's takeover
/// at or before the clock of that takeover, or in a compaction made from there
/// with no record since. Up to that clock the log held no row of its own.
pub(super) fn needs_of_any<'a>(
    copies: impl IntoIterator<Item = &'a StoredReplica>,
    copy: &'a StoredReplica,
) -> Option<&'a StoredLogPosition> {
    if let Some(followed) = needs(copy) {
        return Some(followed);
    }
    let position = copy.log_position.as_ref()?;
    let within = |kept: &StoredTakeover| {
        let of =
            |log_id: &str, generation| log_id == kept.log_id && generation == kept.wal_generation;
        let here = of(&position.log_id, position.wal_generation) && position.clock <= kept.clock;
        let from = position.made_from.as_ref();
        let made = from.is_some_and(|from| {
            of(&from.log_id, from.wal_generation)
                && from.end_clock <= kept.clock
                && position.clock <= from.clock
        });
        here || made
    };
    let mut proofs = (copies.into_iter())
        .filter(|other| other.shard_id == copy.shard_id)
        .filter_map(|other| other.took_over.as_ref());
    proofs.find(|kept| within(kept)).map(|kept| &kept.followed)
}

/// The position in the followed log that a copy needs to hold every row of
/// `primary`, a primary that wrote no record since it took the shard over; `None`
/// when that is not shown.
pub(super) fn needs(primary: &StoredReplica) -> Option<&StoredLogPosition> {
    let kept = primary.took_over.as_ref()?;
    still_as_it_took_over(primary, kept).then_some(&kept.followed)
}
