//! Crash recovery of one generation: find the last durable point the
//! shard's catalog reached and cut every file back to it.
//!
//! Appends are buffered, so a crash between two durable points can leave
//! records on disk that the shard's files never held, and can leave them
//! in some files and not in others. The node does not replay row records
//! at open: its files are what it serves, and the log is cut back to
//! agree with them. The cut is by the generation clock, across the bucket
//! files and the marker file alike, so the records that stay are exactly
//! clocks `1..=fence` and a later append continues at `fence + 1`. What an
//! orderly stop kept behind the durable point stays as well.

use std::collections::HashSet;
use std::io;
use std::path::{Path, PathBuf};

use prost::Message;

use super::after_loss::HeldRows;
use super::calls::WriteCalls;
use super::frames::{read_frame_limited, FrameRead, RecordReader};
use super::kept::KeptRows;
use super::layout::markers_path;
use super::manifest::WalManifest;
use super::merge::{is_damage, Merge, Position};
use super::sources;
use super::tail::generation_files;
use crate::pb::wal::{wal_record, WalRecord};

/// What a reopening node kept of its generation.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Recovery {
    /// The clock of the durable point.
    pub fence_clock: u64,
    /// Complete records the cut dropped, across every file.
    pub dropped: u64,
    /// The row each surviving delete or replacement record retired, in
    /// clock order. A seal publishes its rows without rewriting the
    /// shard's tombstone overlay, so the overlay on disk can be older
    /// than the log's durable point; the node retires these rows again.
    pub tombstones: Vec<u64>,
    /// What could not be read behind the durable point, and is gone too.
    pub damage: Option<String>,
    /// The write calls whose rows survive.
    pub(crate) calls: WriteCalls,
}

/// A durable point: its marker's clock, and how far into every file the
/// records up to it reach.
struct Fence {
    clock: u64,
    positions: Vec<Position>,
    tombstones: usize,
    calls: WriteCalls,
}

/// The row that `op` retires, if it is a delete or a replacement.
pub(super) fn retired_by(op: &wal_record::Op) -> Option<u64> {
    match op {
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
/// this reads none of them. A record that can't be read ends the file, unless
/// a later one of these points is still there: then the damage is before it.
fn last_seal(files: &[PathBuf], gen_dir: &Path, sealed_rows: Option<u64>) -> io::Result<u64> {
    let markers = markers_path(gen_dir);
    let mut last = 0;
    if files.contains(&markers) {
        let mut reader = RecordReader::open(&markers)?;
        loop {
            let place = reader.offset();
            let record = match reader.next_record() {
                Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                    let is_point = |record: &WalRecord| seals(record, sealed_rows, false);
                    match finds_later(&markers, place, last, is_point)? {
                        true => return Err(damaged_before(&markers.display(), &error)),
                        false => break,
                    }
                }
                record => record?,
            };
            let Some(record) = record else { break };
            if seals(&record, sealed_rows, false) {
                last = record.clock;
            }
        }
    }
    Ok(last)
}

/// Whether the file `path` has a record behind `place`, where one can't be read, that
/// `is_point` and is later than clock `after`. Any byte can be the first of its frame.
fn finds_later(
    path: &Path,
    place: u64,
    after: u64,
    is_point: impl Fn(&WalRecord) -> bool,
) -> io::Result<bool> {
    let bytes = std::fs::read(path)?;
    let rest = &bytes[usize::try_from(place)
        .unwrap_or(bytes.len())
        .min(bytes.len())..];
    Ok((0..rest.len()).any(|start| {
        let mut frame = &rest[start..];
        let room = frame.len() as u64;
        let Ok(FrameRead::Frame(payload, _)) = read_frame_limited(&mut frame, &mut 0, room) else {
            return false;
        };
        WalRecord::decode(payload.as_slice())
            .is_ok_and(|record| record.clock > after && is_point(&record))
    }))
}

fn damaged_before(file: &impl std::fmt::Display, error: &io::Error) -> io::Error {
    refuse_damage(&format!("{file}: {error}"))
}

/// Records are gone that a flush may have confirmed. A marker does not say whether its flush
/// went through: the file of markers can reach the disk in one that failed for another file.
pub(super) fn refuse_damage(damage: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "{damage}. The log has a flush or the note of a stop behind that place, so what is \
             lost there can have been confirmed, and nothing is cut. Restore the file, or move the log's \
             folder out of the WAL directory to start a new log over the rows that the shard's \
             files hold"
        ),
    )
}

/// Read the log up to `last_seal` and return the last durable point for
/// `sealed_rows` on the way. A marker past a gap in the clocks does not
/// count: the records it claims to follow are not all on disk.
fn last_durable_point(
    log: &mut Merge,
    last_seal: u64,
    sealed_rows: Option<u64>,
    tombstones: &mut Vec<u64>,
) -> io::Result<Option<Fence>> {
    let mut fence = None;
    let mut rows_before = false;
    let mut calls = WriteCalls::default();
    while let Some(record) = log.next_through(last_seal)? {
        tombstones.extend(record.op.as_ref().and_then(retired_by));
        rows_before |= is_row(&record);
        calls.follow_record(&record);
        if seals(&record, sealed_rows, rows_before) {
            fence = Some(Fence {
                clock: record.clock,
                positions: log.positions(),
                tombstones: tombstones.len(),
                calls: calls.clone(),
            });
        }
    }
    Ok(fence)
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
) -> io::Result<(Merge, Fence)> {
    let files = generation_files(gen_dir)?;
    let last_seal = last_seal(&files, gen_dir, sealed_rows)?;
    let from_the_start = vec![Position::default(); files.len()];
    let mut log = Merge::open(files.into_iter().zip(from_the_start.iter().copied()), 0)?;
    let started_over = manifest.started_over();
    let fence = last_durable_point(&mut log, last_seal, sealed_rows, tombstones)?;
    // Records that go up to the last point are whole, and the damage is behind it.
    let is_short = fence.as_ref().map_or(0, |fence| fence.clock) < last_seal;
    if let Some(damage) = log.damage().filter(|_| is_short) {
        return Err(refuse_damage(&damage));
    }
    let fence = match fence {
        Some(fence) => fence,
        None => match sealed_rows.filter(|&sealed| sealed != started_over) {
            // Every file is cut to empty.
            None => Fence {
                clock: 0,
                positions: from_the_start,
                tombstones: 0,
                calls: WriteCalls::default(),
            },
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
    Ok((log, fence))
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

/// Refuse to cut the files `behind` these places if a row is deleted in the shard's files and
/// not among the `retired` ones, which the log keeps. The files get a delete only after the
/// marker of its flush is synced. So that marker was there and can't be read any more, and the
/// one before it, for as many rows, was taken for the last. Damage in a length looks like a
/// record that a crash left half written, so this doesn't wait for damage.
///
/// Of a row from before the log nobody knows when it was deleted, unless the delete can still
/// be read behind these places.
fn refuse_lost_deletes(
    manifest: &WalManifest,
    retired: &HashSet<u64>,
    behind: Vec<(PathBuf, Position)>,
    held: &dyn HeldRows,
) -> io::Result<()> {
    let started_over = manifest.started_over();
    let deleted = held.deleted()?;
    let lost: HashSet<u64> = (deleted.into_iter())
        .map(|slot| manifest.slot_offset + slot)
        .filter(|row| !retired.contains(row))
        .collect();
    if lost.is_empty() {
        return Ok(());
    }
    let mut found = (lost.iter().copied())
        .filter(|row| row - manifest.slot_offset >= started_over)
        .min();
    for (path, place) in behind {
        if found.is_some() {
            break;
        }
        found = finds_a_delete_of(&lost, &path, place)?;
    }
    match found {
        Some(row) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "row {row} is deleted in the shard's files, and the log has no delete of it up to \
                 the last flush that can be read, so the marker of a later flush is damaged or \
                 gone. Nothing is cut. Restore markers.wal, or move the log's folder out of the \
                 WAL directory to start a new log over the rows that the shard's files hold"
            ),
        )),
        None => Ok(()),
    }
}

/// One of the rows `lost` that a record of the file retires, from `place` up to the first one
/// that can't be read.
fn finds_a_delete_of(lost: &HashSet<u64>, path: &Path, place: Position) -> io::Result<Option<u64>> {
    let mut reader = RecordReader::open_at(path, place.offset, place.records + 1)?;
    loop {
        let record = match reader.next_record() {
            Err(error) if is_damage(&error) => return Ok(None),
            record => record?,
        };
        let Some(record) = record else {
            return Ok(None);
        };
        let row = record.op.as_ref().and_then(retired_by);
        if let Some(row) = row.filter(|row| lost.contains(row)) {
            return Ok(Some(row));
        }
    }
}

/// Cut the generation in `gen_dir` back to the last durable point of a
/// shard whose catalog seals `sealed_rows` rows: the last flush marker
/// naming that count with every clock up to its own on disk. The rows that
/// an orderly stop kept behind it stay, and are returned. A log without a
/// durable point that is not this catalog's is refused before anything is
/// cut, and so is a cut of a delete that the files `held` show
/// ([`refuse_lost_deletes`]).
pub(super) fn cut_to_durable_point<'a>(
    gen_dir: &Path,
    manifest: &WalManifest,
    sealed_rows: u64,
    held: impl Fn() -> Box<dyn HeldRows + 'a>,
) -> io::Result<(Recovery, Option<KeptRows>)> {
    let mut tombstones = Vec::new();
    let (mut log, fence) =
        read_to_durable_point(gen_dir, manifest, Some(sealed_rows), &mut tombstones)?;
    tombstones.truncate(fence.tombstones);
    let files = log.files_at(&fence.positions);
    let rows = (manifest.slot_offset, sealed_rows);
    let from = (fence.clock, &fence.calls);
    let (kept, end) = match KeptRows::find(gen_dir, files, from, rows)? {
        Some((kept, end)) => (Some(kept), end),
        None => (None, fence.positions),
    };
    if sealed_rows > 0 && log.goes_beyond(&end)? {
        let mut retired: HashSet<u64> = tombstones.iter().copied().collect();
        retired.extend(kept.iter().flat_map(KeptRows::retired));
        let behind = log.files_at(&end);
        refuse_lost_deletes(manifest, &retired, behind, held().as_ref())?;
    }
    let sources_end = kept.as_ref().map_or(0, KeptRows::sources_end);
    let sources_end = sources_end.max(log.sources_end());
    let dropped = log.cut(&end)?;
    let sources = sources::cut_damage(gen_dir, sources_end)?;
    let recovery = Recovery {
        fence_clock: fence.clock,
        dropped,
        tombstones,
        damage: log.damage().or(sources),
        calls: fence.calls,
    };
    Ok((recovery, kept))
}
