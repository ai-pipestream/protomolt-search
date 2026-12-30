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
    /// This is the first log that the node has of the shard, under `log_id`. It is
    /// the first one that there ever was if the shard has no row yet. Of rows from
    /// before it nobody knows where they come from.
    pub(super) fn begins(&mut self, log_id: String) {
        let is_empty = self.preexisting_vectors == 0 && self.preexisting_documents == 0;
        self.first_log_id = match is_empty {
            true => log_id.clone(),
            false => String::new(),
        };
        self.log_id = log_id;
        self.earlier.clear();
        self.made_from = None;
    }

    /// A log cut back to before the place where the one before it ended has
    /// lost some of its rows, so it says nothing about that one any more.
    pub(super) fn drop_origin_past(&mut self, end_clock: u64) {
        self.made_from.take_if(|from| from.clock > end_clock);
    }
}

impl WalWriter {
    /// The first log of the shard, or nothing if nobody knows it
    /// ([`WalManifest::first_log_id`]).
    pub fn first_log_id(&self) -> &str {
        &self.manifest.first_log_id
    }

    /// Name the first log of the shard, if this one names none. On disk when it returns.
    pub(crate) fn take_name(&mut self, first_log_id: &str) -> io::Result<()> {
        if !self.manifest.first_log_id.is_empty() {
            return Ok(());
        }
        let mut manifest = self.manifest.clone();
        manifest.first_log_id = first_log_id.into();
        write_manifest(&self.dir, &manifest)?;
        self.manifest = manifest;
        Ok(())
    }

    /// As a version before the names leaves it.
    #[cfg(test)]
    pub(crate) fn forget_name(&mut self) {
        self.manifest.first_log_id.clear();
        write_manifest(&self.dir, &self.manifest).unwrap();
    }

    /// Where a log that takes over from this one at `end_clock` comes from. While
    /// this one has the rows of the one before it, that is the one before: a copy
    /// may have read that to its end, and has everything then.
    pub(crate) fn origin_at(&self, end_clock: u64) -> MadeFrom {
        let unchanged = self.made_from().filter(|from| from.clock == end_clock);
        unchanged.unwrap_or_else(|| MadeFrom {
            wal_generation: self.manifest.generation,
            log_id: self.manifest.log_id.clone(),
            end_clock,
            clock: end_clock,
        })
    }

    /// Note that this log takes over now from `origin` ([`Self::origin_at`]), whose
    /// rows it has. On disk before the log can take that one's place.
    pub(crate) fn takes_over_from(&mut self, origin: MadeFrom) -> io::Result<()> {
        let mut manifest = self.manifest.clone();
        manifest.made_from = Some(MadeFrom {
            clock: self.high_watermark(),
            ..origin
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
