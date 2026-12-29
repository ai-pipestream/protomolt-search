//! Which log a compaction made this one from.
//!
//! A compaction writes the rows that a shard keeps into a log of its own,
//! which numbers them anew. A replica that has read the log before to its end
//! has every row of the new one, although it can't go on in it, and the note
//! kept here is what shows that.

use std::io;

use serde::{Deserialize, Serialize};

use super::manifest::{write_manifest, WalManifest};
use super::writer::WalWriter;
use crate::pb::LogOrigin;

/// The log that a compaction took over (`WalManifest::made_from`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MadeFrom {
    pub wal_generation: u64,
    pub log_id: String,
    /// The last clock that the log before had when this one took over.
    pub end_clock: u64,
    /// The last clock that this log had then: up to it the two hold the same
    /// rows.
    pub clock: u64,
}

impl From<MadeFrom> for LogOrigin {
    fn from(from: MadeFrom) -> Self {
        Self {
            wal_generation: from.wal_generation,
            log_id: from.log_id,
            end_clock: Some(from.end_clock),
            clock: Some(from.clock),
        }
    }
}

impl MadeFrom {
    /// What `from` says, if it lacks no part.
    pub(crate) fn stated(from: LogOrigin) -> Option<Self> {
        Some(Self {
            wal_generation: from.wal_generation,
            end_clock: from.end_clock?,
            clock: from.clock?,
            log_id: Some(from.log_id).filter(|log_id| !log_id.is_empty())?,
        })
    }
}

impl WalManifest {
    /// A log cut back to before the place where the one before it ended has
    /// lost some of its rows, so it says nothing about that one any more.
    pub(super) fn drop_origin_past(&mut self, end_clock: u64) {
        self.made_from.take_if(|from| from.clock > end_clock);
    }
}

impl WalWriter {
    /// Note that this log takes over now from log `log_id` of `wal_generation`,
    /// which ended at `end_clock` and whose rows it has. On disk before the log
    /// can take that one's place.
    pub(crate) fn takes_over_from(
        &mut self,
        wal_generation: u64,
        log_id: String,
        end_clock: u64,
    ) -> io::Result<()> {
        let mut manifest = self.manifest.clone();
        manifest.made_from = Some(MadeFrom {
            wal_generation,
            log_id,
            end_clock,
            clock: self.high_watermark(),
        });
        write_manifest(&self.dir, &manifest)?;
        self.manifest = manifest;
        Ok(())
    }

    /// The log that a compaction made this one from, with the clock up to which
    /// this one still has the same rows. A flush marker changes none.
    pub fn made_from(&self) -> Option<MadeFrom> {
        let mut from = self.manifest.made_from.clone()?;
        let end = self.high_watermark();
        if end < from.clock {
            return None;
        }
        if self.last_change <= from.clock {
            from.clock = end;
        }
        Some(from)
    }
}
