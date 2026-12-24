//! Crash recovery of one generation: find the last durable point the
//! shard's catalog reached and cut every file back to it.
//!
//! Appends are buffered, so a crash between two durable points can leave
//! records on disk that the shard's files never held, and can leave them
//! in some files and not in others. The node does not replay row records
//! at open: its files are what it serves, and the log is cut back to
//! agree with them. The cut is by the generation clock, across the bucket
//! files and the marker file alike, so the records that stay are exactly
//! clocks `1..=fence` and a later append continues at `fence + 1`.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::OpenOptions;
use std::io;
use std::path::{Path, PathBuf};

use super::frames::RecordReader;
use super::layout::markers_path;
use super::manifest::WalManifest;
use super::tail::generation_files;
use crate::pb::wal::{wal_record, WalRecord};

/// What a reopening node kept of its generation.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Recovery {
    /// The clock of the durable point: every record above it was cut.
    pub fence_clock: u64,
    /// Complete records the cut dropped, across every file.
    pub dropped: u64,
    /// The row each surviving delete or replacement record retired, in
    /// clock order. A seal publishes its rows without rewriting the
    /// shard's tombstone overlay, so the overlay on disk can be older
    /// than the log's durable point; the node retires these rows again.
    pub tombstones: Vec<u64>,
}

/// How far into one file the merge has read.
#[derive(Clone, Copy, Default)]
struct Position {
    offset: u64,
    records: u64,
}

/// One file of the generation, read in step with the others.
struct Cursor {
    path: PathBuf,
    reader: RecordReader,
    /// The file's next record and the offset its frame ends at.
    held: Option<(WalRecord, u64)>,
    taken: Position,
}

impl Cursor {
    fn open(path: PathBuf) -> io::Result<Self> {
        let mut cursor = Self {
            reader: RecordReader::open(&path)?,
            path,
            held: None,
            taken: Position::default(),
        };
        cursor.hold_next()?;
        Ok(cursor)
    }

    fn hold_next(&mut self) -> io::Result<()> {
        self.held = self
            .reader
            .next_record()?
            .map(|record| (record, self.reader.offset()));
        Ok(())
    }

    fn held_clock(&self) -> Option<u64> {
        self.held.as_ref().map(|(record, _)| record.clock)
    }

    fn take(&mut self) -> io::Result<WalRecord> {
        let (record, end) = self.held.take().expect("the merge takes a held record");
        self.taken = Position {
            offset: end,
            records: self.taken.records + 1,
        };
        self.hold_next()?;
        Ok(record)
    }

    /// Complete records the file holds past `kept`, read to its end.
    fn records_past(&mut self, kept: Position) -> io::Result<u64> {
        while self.held.is_some() {
            self.take()?;
        }
        Ok(self.taken.records - kept.records)
    }
}

/// A durable point: its marker's clock, and how far into every file the
/// records up to it reach.
struct Fence {
    clock: u64,
    positions: Vec<Position>,
    tombstones: usize,
}

impl Fence {
    /// Nothing in the log is durable: every file is cut to empty.
    fn before_every_record(files: usize) -> Self {
        Self {
            clock: 0,
            positions: vec![Position::default(); files],
            tombstones: 0,
        }
    }
}

/// The row a record retires, if it is a delete or a replacement.
fn retired_row(record: &WalRecord) -> Option<u64> {
    match record.op.as_ref()? {
        wal_record::Op::DeleteDocument(delete) => Some(delete.doc_id),
        wal_record::Op::Replacement(replacement) => Some(replacement.old_doc_id),
        _ => None,
    }
}

fn is_row(record: &WalRecord) -> bool {
    matches!(
        record.op.as_ref(),
        Some(wal_record::Op::AddVectors(_) | wal_record::Op::AddDocuments(_))
    )
}

/// Whether `record` is a durable point of a catalog sealing `sealed_rows`
/// rows: a flush marker for that count, or the bind of a shard that held
/// no row, with no row logged before it. With no catalog to name a count,
/// every flush marker is one.
fn seals(record: &WalRecord, sealed_rows: Option<u64>, rows_before: bool) -> bool {
    match record.op.as_ref() {
        Some(wal_record::Op::Flush(marker)) => {
            sealed_rows.is_none_or(|sealed| marker.sealed_rows == sealed)
        }
        Some(wal_record::Op::Bind(_)) => {
            sealed_rows.is_none_or(|sealed| sealed == 0) && !rows_before
        }
        _ => false,
    }
}

/// The clock of the last record in the marker file that can be a durable
/// point for `sealed_rows`; 0 without one. Rows are in the other files, so
/// this reads none of them.
fn last_seal(cursors: &[Cursor], gen_dir: &Path, sealed_rows: Option<u64>) -> io::Result<u64> {
    let markers = markers_path(gen_dir);
    let mut last = 0;
    if cursors.iter().any(|cursor| cursor.path == markers) {
        let mut reader = RecordReader::open(&markers)?;
        while let Some(record) = reader.next_record()? {
            if seals(&record, sealed_rows, false) {
                last = record.clock;
            }
        }
    }
    Ok(last)
}

/// Read every file in clock order for as long as the clocks run without
/// a gap, up to `last_seal`, and return the last durable point for
/// `sealed_rows` on the way. A marker past a gap does not count: the
/// records it claims to follow are not all on disk.
fn last_durable_point(
    cursors: &mut [Cursor],
    last_seal: u64,
    sealed_rows: Option<u64>,
    tombstones: &mut Vec<u64>,
) -> io::Result<Option<Fence>> {
    let mut order: BinaryHeap<Reverse<(u64, usize)>> = cursors
        .iter()
        .enumerate()
        .filter_map(|(file, cursor)| Some(Reverse((cursor.held_clock()?, file))))
        .collect();
    let mut fence = None;
    let mut expected = 1u64;
    let mut rows_before = false;
    while let Some(Reverse((clock, file))) = order.pop() {
        if clock != expected || clock > last_seal {
            break;
        }
        let record = cursors[file].take()?;
        if let Some(clock) = cursors[file].held_clock() {
            order.push(Reverse((clock, file)));
        }
        tombstones.extend(retired_row(&record));
        rows_before |= is_row(&record);
        if seals(&record, sealed_rows, rows_before) {
            fence = Some(Fence {
                clock,
                positions: cursors.iter().map(|cursor| cursor.taken).collect(),
                tombstones: tombstones.len(),
            });
        }
        expected += 1;
    }
    Ok(fence)
}

/// Cut `cursor`'s file back to `kept` and sync it, so a later sync of the
/// records appended after the cut cannot bring the cut ones back.
fn cut_file(cursor: &mut Cursor, kept: Position) -> io::Result<u64> {
    let dropped = cursor.records_past(kept)?;
    if std::fs::metadata(&cursor.path)?.len() > kept.offset {
        let file = OpenOptions::new().write(true).open(&cursor.path)?;
        file.set_len(kept.offset)?;
        file.sync_all()?;
    }
    Ok(dropped)
}

/// The files of the generation in `gen_dir`, read up to their last durable
/// point for `sealed_rows`, and that point.
///
/// With no such point the log holds nothing durable, which is only so
/// while the catalog still seals the rows the generation started over
/// (`preexisting_*` in its manifest): a log that seals other rows and
/// carries no marker for them is not this catalog's log, and is refused.
fn read_to_durable_point(
    gen_dir: &Path,
    manifest: &WalManifest,
    sealed_rows: Option<u64>,
    tombstones: &mut Vec<u64>,
) -> io::Result<(Vec<Cursor>, Fence)> {
    let mut cursors = generation_files(gen_dir)?
        .into_iter()
        .map(Cursor::open)
        .collect::<io::Result<Vec<_>>>()?;
    let started_over = manifest.started_over();
    let last_seal = last_seal(&cursors, gen_dir, sealed_rows)?;
    let fence = match last_durable_point(&mut cursors, last_seal, sealed_rows, tombstones)? {
        Some(fence) => fence,
        None => match sealed_rows.filter(|&sealed| sealed != started_over) {
            None => Fence::before_every_record(cursors.len()),
            Some(sealed_rows) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "the catalog seals {sealed_rows} rows but the log at {} holds no durable \
                         point for them (a flush marker for that count with every earlier record \
                         on disk) and started over {started_over} rows; the log does not describe \
                         this catalog and is left as it is. A snapshot install interrupted before \
                         it rotated the log, or a log from before logging was switched off or \
                         retired, leaves this. Restore the log, or move it aside to start a new \
                         one over the rows the shard holds",
                        gen_dir.display()
                    ),
                ))
            }
        },
    };
    Ok((cursors, fence))
}

/// Where a node that opened the generation in `gen_dir` now would go on:
/// the clock of its last durable point, or 0 with nothing durable in it.
/// Another node may be writing to the log. `sealed_rows` is what the
/// catalog seals, read before this call: the marker of a seal that is
/// still being written names a point the catalog has not reached. For a
/// log without its catalog the last flush marker is the point.
pub fn durable_clock(
    gen_dir: &Path,
    manifest: &WalManifest,
    sealed_rows: Option<u64>,
) -> io::Result<u64> {
    let (_, fence) = read_to_durable_point(gen_dir, manifest, sealed_rows, &mut Vec::new())?;
    Ok(fence.clock)
}

/// Cut the generation in `gen_dir` back to the last durable point of a
/// shard whose catalog seals `sealed_rows` rows: the last flush marker
/// naming that count with every clock up to its own on disk. A log
/// without one that is not this catalog's is refused before anything is
/// cut.
pub fn cut_to_durable_point(
    gen_dir: &Path,
    manifest: &WalManifest,
    sealed_rows: u64,
) -> io::Result<Recovery> {
    let mut tombstones = Vec::new();
    let (mut cursors, fence) =
        read_to_durable_point(gen_dir, manifest, Some(sealed_rows), &mut tombstones)?;
    tombstones.truncate(fence.tombstones);
    let mut dropped = 0u64;
    for (cursor, kept) in cursors.iter_mut().zip(&fence.positions) {
        dropped += cut_file(cursor, *kept)?;
    }
    Ok(Recovery {
        fence_clock: fence.clock,
        dropped,
        tombstones,
    })
}
