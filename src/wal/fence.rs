//! Which of this writer's flush markers is in force, and what was logged
//! after it.
//!
//! A flush marker becomes the shard's durable point only once it is
//! synced and the catalog seals the rows it names; until then a crash
//! reopens the shard at the marker before it. The node writes its
//! tombstone overlay to match: a delete logged after the marker in force
//! would be cut from the log by such a reopen, so it stays out of the
//! file.
//!
//! A marker can only follow rows below its count, so a delete logged
//! after an unsealed row cannot be fenced until that row seals. The
//! writer keeps the window as small as the log allows: a row record that
//! would close it over markerless records is preceded by a marker of its
//! own, which the next sync makes a durable point.

use std::fs::File;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use super::bucket::ToSync;
#[cfg(test)]
use super::faults::{self, Step};
use super::trouble::Trouble;
use super::writer::WalWriter;
use crate::pb::wal::{wal_record, FlushMarker};

/// The writer's flush markers and the tombstones logged past the one in
/// force.
#[derive(Debug, Default)]
pub(super) struct FenceLedger {
    /// Clock of the marker in force; 0 before the first.
    in_force: u64,
    /// Every clock up to this one is synced.
    synced: u64,
    /// `(sealed_rows, clock)` of each marker appended after the one in
    /// force.
    markers: Vec<(u64, u64)>,
    /// Clock of the last marker appended, in force or not.
    last_marker: u64,
    /// The rows the last marker names, or the generation started over:
    /// every row record so far is below this count or follows that
    /// marker. `None` on a writer resumed without a recovery, which does
    /// not know and so fences nothing by itself.
    fenced_rows: Option<u64>,
    /// Whether a row record was logged after the last marker.
    rows_since_marker: bool,
    /// `(clock, row)` of every delete and replacement logged after the
    /// marker in force.
    unfenced: Vec<(u64, u64)>,
    /// Rows the log retired up to the point a reopen kept, for the node
    /// to retire again; see [`super::recover::Recovery::tombstones`].
    recovered: Vec<u64>,
    /// Every delete and replacement up to this clock was reported
    /// durable by a flush, here or in the generation this one rewrote,
    /// or was kept by the reopen that resumed this log.
    acknowledged: u64,
}

/// Where a [`FenceLedger`] stands, to go back to while nothing but [`FenceLedger::record`]
/// has changed it.
pub(super) struct FenceMark {
    markers: usize,
    unfenced: usize,
    last_marker: u64,
    fenced_rows: Option<u64>,
    rows_since_marker: bool,
}

impl FenceLedger {
    pub(super) fn mark(&self) -> FenceMark {
        FenceMark {
            markers: self.markers.len(),
            unfenced: self.unfenced.len(),
            last_marker: self.last_marker,
            fenced_rows: self.fenced_rows,
            rows_since_marker: self.rows_since_marker,
        }
    }

    pub(super) fn go_back(&mut self, mark: FenceMark) {
        self.markers.truncate(mark.markers);
        self.unfenced.truncate(mark.unfenced);
        self.last_marker = mark.last_marker;
        self.fenced_rows = mark.fenced_rows;
        self.rows_since_marker = mark.rows_since_marker;
    }

    /// The ledger of a generation that starts over `rows` rows and holds
    /// no record yet.
    pub(super) fn starting_over(rows: u64) -> Self {
        Self {
            fenced_rows: Some(rows),
            ..Self::default()
        }
    }

    /// The ledger of a generation reopened at the durable point `clock`
    /// under a catalog that seals `sealed_rows` rows.
    pub(super) fn reopened(clock: u64, sealed_rows: u64) -> Self {
        Self {
            in_force: clock,
            synced: clock,
            last_marker: clock,
            fenced_rows: Some(sealed_rows),
            acknowledged: clock,
            ..Self::default()
        }
    }

    pub(super) fn synced_through(&mut self, clock: u64) {
        self.synced = self.synced.max(clock);
    }

    /// Hand the rows in `recovered` to the node, to retire them again.
    pub(super) fn retiring(mut self, recovered: Vec<u64>) -> Self {
        self.recovered = recovered;
        self
    }

    pub(super) fn retires(&mut self, rows: Vec<u64>) {
        self.recovered = rows;
    }

    /// The marker `op` needs ahead of it: a row record about to follow
    /// records that no marker fences yet, with no row among them. Once
    /// the row is in, nothing fences them until it seals.
    pub(super) fn marker_ahead_of(
        &self,
        op: &wal_record::Op,
        high_watermark: u64,
    ) -> Option<FlushMarker> {
        let is_row = matches!(
            op,
            wal_record::Op::AddVectors(_) | wal_record::Op::AddDocuments(_)
        );
        if !is_row || self.rows_since_marker || high_watermark == self.last_marker {
            return None;
        }
        self.fenced_rows
            .map(|sealed_rows| FlushMarker { sealed_rows })
    }

    fn marked(&mut self, sealed_rows: u64, clock: u64) {
        self.markers.push((sealed_rows, clock));
        self.last_marker = clock;
        self.fenced_rows = Some(sealed_rows);
        self.rows_since_marker = false;
    }

    /// Note a record appended at `clock`.
    pub(super) fn record(&mut self, clock: u64, op: &wal_record::Op) {
        match op {
            wal_record::Op::Flush(marker) => self.marked(marker.sealed_rows, clock),
            // A shard binds while it holds no row, so its bind is a
            // durable point of the empty shard.
            wal_record::Op::Bind(_) if !self.rows_since_marker && self.fenced_rows == Some(0) => {
                self.marked(0, clock)
            }
            wal_record::Op::AddVectors(_) | wal_record::Op::AddDocuments(_) => {
                self.rows_since_marker = true
            }
            wal_record::Op::DeleteDocument(delete) => self.unfenced.push((clock, delete.doc_id)),
            wal_record::Op::Replacement(replacement) => {
                self.unfenced.push((clock, replacement.old_doc_id))
            }
            _ => {}
        }
    }
}

/// A sync of the log begun under the shard's lock and finished without
/// it: the buffers are handed to the kernel under the lock, and the
/// fsyncs, which can take as long as the disk likes, run on these
/// handles.
pub(crate) struct LogSync {
    generation: u64,
    through: u64,
    dir: PathBuf,
    files: Vec<ToSync>,
    trouble: Arc<Trouble>,
}

/// What a finished [`LogSync`] made durable.
pub(crate) struct Synced {
    generation: u64,
    through: u64,
}

impl LogSync {
    /// Fsync every file in the order taken, then the generation directory.
    pub(crate) fn finish(self) -> io::Result<Synced> {
        let synced = self.sync();
        synced.inspect_err(|error| self.trouble.began(&self.dir, "sync", error))?;
        Ok(Synced {
            generation: self.generation,
            through: self.through,
        })
    }

    pub(super) fn sync(&self) -> io::Result<()> {
        // The kernel says of each file by itself that it could not write it, and once. So
        // every file is asked, and all that can't be trusted are written anew together.
        let mut synced = Ok(());
        for file in &self.files {
            synced = synced.and(file.sync(&self.trouble));
        }
        synced?;
        let dir = File::open(&self.dir)?;
        #[cfg(test)]
        let synced = faults::before(Step::Sync, &dir).and_then(|()| dir.sync_all());
        #[cfg(not(test))]
        let synced = dir.sync_all();
        synced.inspect_err(|_| {
            // The names of new files may be gone, and nobody hears of it again.
            self.files.iter().for_each(|file| file.syncs.distrust());
            self.trouble.distrust();
        })
    }
}

impl Synced {
    /// The clock the log is durable through.
    pub(crate) fn through(&self) -> u64 {
        self.through
    }
}

impl WalWriter {
    /// Hand every buffered record to the kernel and return the handles
    /// whose fsync makes the log durable through the current watermark.
    /// The source file's handle comes first, so its bytes are durable
    /// ahead of any row that refers to them.
    pub(crate) fn begin_sync(&mut self) -> io::Result<LogSync> {
        let files = self.files_to_sync();
        files.inspect_err(|error| self.trouble.began(&self.dir, "write to", error))
    }

    pub(super) fn files_to_sync(&mut self) -> io::Result<LogSync> {
        self.settle_owed_state()?;
        let mut files = Vec::with_capacity(self.buckets.len() + 2);
        if let Some(sources) = self.sources.as_ref() {
            files.push(sources.prepare_sync()?);
        }
        for (bucket, writer) in &mut self.buckets {
            files.push(
                writer
                    .prepare_sync()
                    .map_err(|e| io::Error::new(e.kind(), format!("bucket {bucket}: {e}")))?,
            );
        }
        files.push(self.markers.prepare_sync()?);
        Ok(LogSync {
            generation: self.manifest.generation,
            through: self.high_watermark(),
            dir: self.dir.clone(),
            files,
            trouble: Arc::clone(&self.trouble),
        })
    }

    /// Record a finished sync of this generation.
    pub(crate) fn note_synced(&mut self, synced: Synced) {
        if synced.generation == self.manifest.generation {
            self.note_synced_through(synced.through);
        }
    }

    pub(super) fn note_synced_through(&mut self, through: u64) {
        self.fence.synced_through(through);
        if through == self.high_watermark() {
            self.dirty = false;
        }
    }

    /// The catalog seals `sealed_rows` rows: the last synced flush marker
    /// for that count is the durable point now. With no such marker
    /// nothing changes.
    pub(crate) fn flush_marker_in_force(&mut self, sealed_rows: u64) {
        let fence = &mut self.fence;
        let durable = fence
            .markers
            .iter()
            .rev()
            .find(|(rows, clock)| *rows == sealed_rows && *clock <= fence.synced);
        if let Some(&(_, clock)) = durable {
            fence.in_force = clock;
            fence.markers.retain(|(_, appended)| *appended > clock);
            fence.unfenced.retain(|(logged, _)| *logged > clock);
        }
    }

    /// Clock of the flush marker in force: a crash now reopens the log
    /// with the records up to it.
    pub(crate) fn durable_clock(&self) -> u64 {
        self.fence.in_force
    }

    /// Whether the log's last record is a flush marker for `sealed_rows`,
    /// or the log holds no record and started over that many rows.
    pub(crate) fn ends_at_marker_for(&self, sealed_rows: u64) -> bool {
        self.high_watermark() == self.fence.last_marker
            && self.fence.fenced_rows == Some(sealed_rows)
    }

    /// Clock of the first flush marker appended for `sealed_rows` that is
    /// not in force yet: the one a freeze of those rows logged.
    pub(crate) fn first_marker_for(&self, sealed_rows: u64) -> Option<u64> {
        self.fence
            .markers
            .iter()
            .find(|(rows, _)| *rows == sealed_rows)
            .map(|(_, clock)| *clock)
    }

    /// Clock of the last synced flush marker for `sealed_rows` that is not in force yet, and
    /// whether there is a later one: a flush can fail behind its marker, and the next open
    /// goes by the markers that it finds.
    pub(super) fn markers_for(&self, sealed_rows: u64) -> (Option<u64>, bool) {
        let markers = self.fence.markers.iter().rev();
        let mut clocks = markers
            .filter(|(rows, _)| *rows == sealed_rows)
            .map(|it| it.1);
        let last = clocks.next();
        let is_synced = |clock: &u64| *clock <= self.fence.synced;
        match last.filter(is_synced) {
            Some(clock) => (Some(clock), false),
            None => (clocks.find(is_synced), last.is_some()),
        }
    }

    /// `(clock, row)` of the deletes and replacements logged after
    /// `clock` and after the flush marker in force.
    pub(crate) fn retired_after(&self, clock: u64) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.fence
            .unfenced
            .iter()
            .filter(move |(logged, _)| *logged > clock)
            .copied()
    }

    /// The clock through which a flush reported this log's deletes and
    /// replacements durable.
    pub(crate) fn acknowledged_clock(&self) -> u64 {
        self.fence.acknowledged
    }

    /// A flush reported every delete and replacement up to `clock`
    /// durable.
    pub(crate) fn note_acknowledged(&mut self, clock: u64) {
        self.fence.acknowledged = self.fence.acknowledged.max(clock);
    }

    /// The rows the reopened log retired up to its durable point, handed
    /// over once.
    pub(crate) fn take_recovered_tombstones(&mut self) -> Vec<u64> {
        std::mem::take(&mut self.fence.recovered)
    }
}
