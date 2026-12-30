//! How far each copy of a shard has read which log, and what two such positions
//! say about each other.

use serde::{Deserialize, Serialize};

use crate::pb::LogPosition;
use crate::wal::MadeFrom;

/// Whether a copy at `position` has every record that one at `other` has, as far as
/// the two positions tell.
#[cfg(feature = "net")]
pub(crate) fn has_all_of(position: &LogPosition, other: &LogPosition) -> bool {
    StoredLogPosition::from(position.clone()).has_all_of(&other.clone().into())
}

/// Whether the logs of the two positions are one, or a compaction made one from the other,
/// or both from a third. The rows in them are then of one shard.
#[cfg(feature = "net")]
pub(crate) fn are_of_one_shard(one: &LogPosition, other: &LogPosition) -> bool {
    let [one, other] = [one, other].map(|it| StoredLogPosition::from(it.clone()));
    let origin = |it: &StoredLogPosition| {
        let from = it.made_from.as_ref();
        from.map(|from| (from.log_id.clone(), from.wal_generation))
    };
    !one.log_id.is_empty()
        && !other.log_id.is_empty()
        && (one.same_log(&other)
            || one.compaction_of(&other).is_some()
            || other.compaction_of(&one).is_some()
            || origin(&one).is_some_and(|from| Some(from) == origin(&other)))
}

/// A WAL position: comparable only within one log, named by its random
/// identity, and with the log that a compaction made that one from.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredLogPosition {
    pub(super) log_id: String,
    pub(super) wal_generation: u64,
    pub(super) clock: u64,
    /// The log that a compaction made this one from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) made_from: Option<MadeFrom>,
}

impl StoredLogPosition {
    /// Whether the two positions number the same log.
    pub(super) fn same_log(&self, other: &Self) -> bool {
        self.log_id == other.log_id && self.wal_generation == other.wal_generation
    }

    /// The compaction that made the log of this position from the one of
    /// `other`, if one did.
    pub(super) fn compaction_of(&self, other: &Self) -> Option<&MadeFrom> {
        let from = self.made_from.as_ref()?;
        (from.log_id == other.log_id && from.wal_generation == other.wal_generation).then_some(from)
    }

    /// Whether compactions made the logs of both positions from one, and this
    /// one had every record then that the other one had.
    fn made_from_as_much_as(&self, other: &Self) -> bool {
        let (Some(from), Some(others)) = (&self.made_from, &other.made_from) else {
            return false;
        };
        (&from.log_id, from.wal_generation) == (&others.log_id, others.wal_generation)
            && from.end_clock >= others.end_clock
    }

    /// Whether fewer rows here can hold as much as more of them at `other`: a
    /// compaction drops the rows deleted before it. In one log the two have the
    /// same rows up to the lower clock, however that log was made.
    pub(super) fn can_have_fewer_rows(&self, other: &Self) -> bool {
        !self.same_log(other)
            && (self.compaction_of(other).is_some() || self.made_from_as_much_as(other))
    }

    /// Whether a copy here has every record that one at `other` has. Two logs
    /// compare only over a compaction that made the one from the other, or over
    /// two that made them from one log.
    pub(super) fn has_all_of(&self, other: &Self) -> bool {
        if self.same_log(other) {
            return self.clock >= other.clock;
        }
        // This copy has read the log before to its end, and the compacted one
        // has taken nothing since.
        let was_complete =
            |from: &MadeFrom| self.clock >= from.end_clock && other.clock <= from.clock;
        // This copy is in the compacted log, and has read there what came from
        // the log before, which the other one is still in.
        let took_over = |from: &MadeFrom| self.clock >= from.clock && other.clock <= from.end_clock;
        // This copy has read what came from the log that both were made from, and
        // the other one has taken nothing since.
        let is_past = |from: &MadeFrom| self.clock >= from.clock;
        let is_unchanged = |from: &MadeFrom| other.clock <= from.clock;
        other.compaction_of(self).is_some_and(was_complete)
            || self.compaction_of(other).is_some_and(took_over)
            || (self.made_from_as_much_as(other)
                && self.made_from.as_ref().is_some_and(is_past)
                && other.made_from.as_ref().is_some_and(is_unchanged))
    }
}

impl From<LogPosition> for StoredLogPosition {
    fn from(position: LogPosition) -> Self {
        Self {
            log_id: position.log_id,
            wal_generation: position.wal_generation,
            clock: position.clock,
            made_from: position.made_from.and_then(MadeFrom::stated),
        }
    }
}

impl From<StoredLogPosition> for LogPosition {
    fn from(position: StoredLogPosition) -> Self {
        Self {
            log_id: position.log_id,
            wal_generation: position.wal_generation,
            clock: position.clock,
            made_from: position.made_from.map(Into::into),
        }
    }
}
