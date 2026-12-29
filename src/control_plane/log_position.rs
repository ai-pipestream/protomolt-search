//! How far each copy of a shard has read which log, and what two such positions
//! say about each other.

use serde::{Deserialize, Serialize};

use crate::pb::LogPosition;
use crate::wal::MadeFrom;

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

    /// Whether a copy here has every record that one at `other` has. Two logs
    /// compare only over a compaction that made the one from the other.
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
        other.compaction_of(self).is_some_and(was_complete)
            || self.compaction_of(other).is_some_and(took_over)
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
