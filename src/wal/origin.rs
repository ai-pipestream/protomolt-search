//! Which log a compaction made this one from, and which other logs this one has
//! taken in.
//!
//! A compaction writes the rows that a shard keeps into a log of its own,
//! which numbers them anew. A replica that has read the log before to its end
//! has every row of the new one, although it can't go on in it, and the note
//! kept here is what shows that.

use std::io;

use serde::{Deserialize, Serialize};

use super::manifest::{write_manifest, EarlierLog, WalManifest};
use super::writer::WalWriter;
use crate::pb::LogOrigin;

/// How many logs one names that it has taken in, the latest ones. Of a copy that
/// stands in an older one nobody knows whether it has rows of its own: a list this
/// long may have dropped names, and a node that compares against it says so.
pub const REMEMBERED: usize = 128;

/// Another log that one has every record of up to a clock
/// (`WalManifest::took_in`): the log of the primary before, when this one took
/// the shard over, or one that an image or a compaction named.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TakenIn {
    pub log_id: String,
    pub end_clock: u64,
    /// The log that names it has those records from this clock of its own on.
    pub clock: u64,
}

impl From<&TakenIn> for EarlierLog {
    fn from(log: &TakenIn) -> Self {
        Self {
            log_id: log.log_id.clone(),
            end_clock: log.end_clock,
        }
    }
}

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
    /// The identities the log before wrote under before its restarts, each with
    /// its end: a position in one of them is in the log before.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub earlier: Vec<EarlierLog>,
    /// Where the log before was quiet when this one took over
    /// ([`WalWriter::quiet_since`]), in its clocks. `None` when that was not shown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quiet_since: Option<u64>,
}

impl From<MadeFrom> for LogOrigin {
    fn from(from: MadeFrom) -> Self {
        Self {
            wal_generation: from.wal_generation,
            log_id: from.log_id,
            end_clock: Some(from.end_clock),
            clock: Some(from.clock),
            earlier: (from.earlier.into_iter())
                .map(|it| crate::pb::LogEnd {
                    log_id: it.log_id,
                    end_clock: it.end_clock,
                })
                .collect(),
            quiet_since: from.quiet_since,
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
            earlier: (from.earlier.into_iter())
                .map(|it| EarlierLog {
                    log_id: it.log_id,
                    end_clock: it.end_clock,
                })
                .collect(),
            quiet_since: from.quiet_since,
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
        self.took_in.clear();
        self.made_from = None;
        self.after_loss = None;
    }

    /// A log cut back to before the place where the one before it ended has
    /// lost some of its rows, so it says nothing about that one any more.
    pub(super) fn drop_origin_past(&mut self, end_clock: u64) {
        self.made_from.take_if(|from| from.clock > end_clock);
        self.took_in.retain(|log| log.clock <= end_clock);
    }

    /// From `clock` on, this log has every record of `logs`, each up to its end.
    /// A log named again with a later end moves to the back.
    pub(super) fn take_in(&mut self, logs: Vec<EarlierLog>, clock: u64) {
        for EarlierLog { log_id, end_clock } in logs {
            let known = self.took_in.iter().position(|log| log.log_id == log_id);
            if let Some(at) = known {
                if self.took_in[at].end_clock >= end_clock {
                    continue;
                }
                self.took_in.remove(at);
            }
            self.took_in.push(TakenIn {
                log_id,
                end_clock,
                clock,
            });
        }
        let too_many = self.took_in.len().saturating_sub(REMEMBERED);
        self.took_in.drain(..too_many);
    }

    /// Every other log, and every identity of this one but its present one, that
    /// this log has the records of, each up to its end.
    pub fn passed_through(&self) -> Vec<EarlierLog> {
        let took_in = self.took_in.iter().map(EarlierLog::from);
        took_in.chain(self.earlier.iter().cloned()).collect()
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
            earlier: self.manifest.earlier.clone(),
            quiet_since: self.quiet_since().filter(|quiet| *quiet <= end_clock),
        })
    }

    /// Note that this log takes over now from `origin` ([`Self::origin_at`]), whose
    /// rows it has, and from the logs that one took in (`took_in`). On disk before
    /// the log can take that one's place.
    pub(crate) fn takes_over_from(
        &mut self,
        origin: MadeFrom,
        took_in: Vec<EarlierLog>,
    ) -> io::Result<()> {
        let mut manifest = self.manifest.clone();
        manifest.take_in(took_in, self.high_watermark());
        manifest.made_from = Some(MadeFrom {
            clock: self.high_watermark(),
            ..origin
        });
        write_manifest(&self.dir, &manifest)?;
        self.manifest = manifest;
        Ok(())
    }

    /// Note that this log has every record of `logs` from now on, each up to its
    /// end. It holds them in its records up to here: a recovery that cuts the log
    /// back before here drops the note ([`WalManifest::drop_origin_past`]).
    ///
    /// The records go to the disk first. A crash after the note would otherwise
    /// lose an unsynced tail and, with it, the note.
    pub(crate) fn takes_in(&mut self, logs: Vec<EarlierLog>) -> io::Result<()> {
        if logs.is_empty() {
            return Ok(());
        }
        self.flush()?;
        let mut manifest = self.manifest.clone();
        manifest.take_in(logs, self.high_watermark());
        if manifest != self.manifest {
            write_manifest(&self.dir, &manifest)?;
            self.manifest = manifest;
            self.took_in_anew();
        }
        Ok(())
    }

    /// The clock since which this log holds no record that changes what the shard
    /// serves, when that is where it took other logs in: its rows are those it had
    /// there. A takeover that wrote nothing since, and a compaction, are such places.
    ///
    /// Read from the records on disk, not kept apart: the first record that changes
    /// the shard ends it in the same write, and a recovery that loses that record
    /// loses its row too. `None` after a restart since the place, because a
    /// recovery may have cut back records that a client was told of.
    pub fn quiet_since(&self) -> Option<u64> {
        let place = self.manifest.took_in.iter().map(|log| log.clock).max()?;
        let restarted =
            self.reopened || (self.manifest.earlier.iter()).any(|log| log.end_clock >= place);
        let quiet = self.last_change <= place && place <= self.high_watermark();
        // A compaction copies the log it was made from: quiet there only if that
        // log was quiet when it was made. A log that had changed since its last
        // takeover, or restarted since, gives none to its compaction.
        let from = self.manifest.made_from.as_ref();
        let loud_source =
            from.is_some_and(|from| from.clock == place && from.quiet_since.is_none());
        (quiet && !restarted && !loud_source && !self.quiet_hold.ended()).then_some(place)
    }

    /// The other logs that this one has taken in ([`WalManifest::took_in`]).
    pub fn took_in(&self) -> Vec<EarlierLog> {
        self.manifest.took_in.iter().map(EarlierLog::from).collect()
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
