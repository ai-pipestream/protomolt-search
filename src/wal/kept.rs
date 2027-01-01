//! The rows an orderly stop leaves unsealed, kept in the log for the next
//! start.
//!
//! An open cuts the log back to its last durable point, because after a
//! crash the clients send again what they sent since the last flush. After
//! an orderly stop nobody does. The stop has every record on disk and says
//! so in a note beside them; the open then keeps those records, and the
//! node applies them again before it takes another write.
//!
//! The note names the last record by its clock and by the checksum of its
//! frame. A build that does not know the note cuts the records and logs
//! others at their clocks, and the note does not describe that log.

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

use serde::{Deserialize, Serialize};

use super::calls::WriteCalls;
use super::fence::FenceLedger;
use super::merge::{Merge, Position};
use super::recover::{refuse_damage, retired_by};
use super::writer::WalWriter;
use crate::pb::wal::{wal_record, LoggedAddVectors, WalRecord};

/// The last record that a stop kept.
#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Note {
    clock: u64,
    crc32: u32,
}

/// Where a stop leaves its note, inside a generation directory.
pub(crate) fn note_path(gen_dir: &Path) -> PathBuf {
    gen_dir.join("kept-rows.toml")
}

fn read_note(gen_dir: &Path) -> io::Result<Option<Note>> {
    let path = note_path(gen_dir);
    let unreadable = |error: String| {
        let refusal = format!(
            "{} says which rows the last stop kept in the log and cannot be read: {error}. \
             Restore the file, or remove it to go on without those rows",
            path.display()
        );
        io::Error::new(io::ErrorKind::InvalidData, refusal)
    };
    match std::fs::read_to_string(&path) {
        Ok(text) => toml::from_str(&text)
            .map(Some)
            .map_err(|error| unreadable(error.to_string())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(unreadable(error.to_string())),
    }
}

/// What a note takes on the disk at most.
const NOTE_ROOM: usize = 4 << 10;

fn next_note_path(gen_dir: &Path) -> PathBuf {
    note_path(gen_dir).with_extension("toml.room")
}

/// Take the room of a note now: a shard on a full disk can be stopped as well, and its rows
/// are gone without the note. Without room now, the stop has to find some.
pub(super) fn reserve_note(gen_dir: &Path) {
    let next = next_note_path(gen_dir);
    if std::fs::write(&next, [b'\n'; NOTE_ROOM]).is_err() {
        let _ = std::fs::remove_file(&next);
    }
}

/// Durable when this returns, and never half of a note.
fn write_note(gen_dir: &Path, note: &Note) -> io::Result<()> {
    let path = note_path(gen_dir);
    let next = next_note_path(gen_dir);
    let text = toml::to_string(note).map_err(io::Error::other)?;
    // Over the bytes that are there, which need no new room.
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&next)?;
    file.write_all(text.as_bytes())?;
    file.set_len(text.len() as u64)?;
    file.sync_all()?;
    std::fs::rename(&next, &path)?;
    #[cfg(test)]
    super::faults::before_folder_sync(gen_dir)?;
    crate::postings::fsync_parent(&path)
}

/// Remove a note that says nothing about the log any more.
pub(super) fn remove_note(gen_dir: &Path) -> io::Result<()> {
    let path = note_path(gen_dir);
    match std::fs::remove_file(&path) {
        Ok(()) => crate::postings::fsync_parent(&path),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// How many rows a vector record holds.
pub(crate) fn rows_of(vectors: &LoggedAddVectors) -> u64 {
    vectors.batch.as_ref().map_or(0, |batch| {
        batch.vectors.len() as u64 / u64::from(batch.dim.max(1))
    })
}

/// The records behind the durable point that a reopened log still holds,
/// and what they add to the shard.
#[derive(Debug)]
pub(crate) struct KeptRows {
    /// Where each file goes on behind the durable point.
    files: Vec<(PathBuf, Position)>,
    after: u64,
    through: u64,
    crc32: u32,
    /// The id of the shard's first row, and how many rows its catalog seals.
    slot_offset: u64,
    sealed_rows: u64,
    /// The id behind the last vector and the one behind the last document;
    /// 0 for a kind that is not among them.
    vector_tip: u64,
    document_tip: u64,
    deleted: Vec<u64>,
    /// Those and the ones that they replace.
    retired: Vec<u64>,
    /// Up to where they need the file of sources.
    sources_end: u64,
    ledger: FenceLedger,
    calls: WriteCalls,
    /// The process ends: they stay what they are until the next one.
    stay: bool,
    /// How many rows they are, for [`KeptRows::watch`].
    count: Arc<u64>,
}

impl KeptRows {
    /// What the last stop kept of the log in `gen_dir`, whose durable point
    /// is at clock `after`, behind the rows of these `calls`, and at these
    /// positions of its `files`; and how
    /// far each file then goes. The catalog seals `sealed_rows` rows from
    /// `slot_offset` on. `None` without a note, and with one that does not
    /// describe this log.
    pub(super) fn find(
        gen_dir: &Path,
        files: Vec<(PathBuf, Position)>,
        (after, calls): (u64, &WriteCalls),
        (slot_offset, sealed_rows): (u64, u64),
    ) -> io::Result<Option<(Self, Vec<Position>)>> {
        let Some(note) = read_note(gen_dir)?.filter(|note| note.clock > after) else {
            return Ok(None);
        };
        let mut merge = Merge::open(files.clone(), after)?;
        let mut kept = Self {
            files,
            after,
            through: note.clock,
            crc32: note.crc32,
            slot_offset,
            sealed_rows,
            vector_tip: 0,
            document_tip: 0,
            deleted: Vec::new(),
            retired: Vec::new(),
            sources_end: 0,
            ledger: FenceLedger::reopened(after, sealed_rows),
            calls: calls.clone(),
            stay: false,
            count: Arc::default(),
        };
        while let Some(record) = merge.next_through(note.clock)? {
            kept.track(record);
        }
        if merge.last().0 < note.clock {
            if let Some(damage) = merge.damage() {
                return Err(refuse_damage(&damage));
            }
        }
        if merge.last() != (note.clock, note.crc32) {
            eprintln!(
                "wal: {} names rows that this log does not hold; an older build has written to \
                 it since, and they are gone",
                note_path(gen_dir).display()
            );
            return Ok(None);
        }
        kept.ledger.synced_through(note.clock);
        kept.sources_end = merge.sources_end();
        kept.count = Arc::new(kept.rows());
        Ok(Some((kept, merge.positions())))
    }

    /// The rows that they delete or replace.
    pub(super) fn retired(&self) -> impl Iterator<Item = u64> + '_ {
        self.retired.iter().copied()
    }

    pub(super) fn sources_end(&self) -> u64 {
        self.sources_end
    }

    fn track(&mut self, record: WalRecord) {
        let Some(op) = record.op else { return };
        self.retired.extend(retired_by(&op));
        match &op {
            wal_record::Op::AddDocuments(add) => {
                self.document_tip = add.first_id + add.documents.len() as u64;
            }
            wal_record::Op::AddVectors(add) => self.vector_tip = add.first_id + rows_of(add),
            wal_record::Op::DeleteDocument(delete) => self.deleted.push(delete.doc_id),
            _ => {}
        }
        self.ledger.record(record.clock, &op);
        self.calls.follow(&op);
    }

    /// The write calls of the log up to its last record.
    pub(super) fn take_calls(&mut self) -> WriteCalls {
        std::mem::take(&mut self.calls)
    }

    pub(super) fn take_ledger(&mut self) -> FenceLedger {
        std::mem::take(&mut self.ledger)
    }

    /// The vectors and the document slots of the shard once the rows are
    /// back; 0 for a kind that is not among them.
    pub(crate) fn slots(&self) -> (u64, u64) {
        let slots = |tip: u64| tip.saturating_sub(self.slot_offset);
        (slots(self.vector_tip), slots(self.document_tip))
    }

    /// Whether the kept records add a vector.
    pub(crate) fn hold_vectors(&self) -> bool {
        self.vector_tip != 0
    }

    /// The slot of a row that the log names.
    pub(crate) fn slot_of(&self, row: u64) -> u64 {
        row.wrapping_sub(self.slot_offset)
    }

    /// How many rows they are.
    pub(crate) fn rows(&self) -> u64 {
        let (vectors, documents) = self.slots();
        vectors.max(documents).saturating_sub(self.sealed_rows)
    }

    /// How many rows they are, for a reader without the shard's lock: it is
    /// there for as long as the log keeps them for the shard.
    pub(crate) fn watch(&self) -> Weak<u64> {
        Arc::downgrade(&self.count)
    }

    /// The rows that the kept records delete, without those they replace.
    pub(crate) fn deleted(&self) -> &[u64] {
        &self.deleted
    }

    pub(crate) fn records(&self) -> io::Result<KeptRecords> {
        Ok(KeptRecords {
            merge: Merge::open(self.files.clone(), self.after)?,
            through: self.through,
        })
    }
}

/// How far the note of a stop goes that stands beside a log. The next start brings the rows
/// back that it covers, also those that the shard has applied again since.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Noted {
    /// The rows of the shard up to the last one that it covers.
    rows: u64,
    /// The clock of the last record that it covers.
    clock: u64,
    /// A later note may be there too: the folder's sync failed behind it.
    maybe_more: bool,
}

/// The kept records in the order they were logged.
pub(crate) struct KeptRecords {
    merge: Merge,
    through: u64,
}

impl KeptRecords {
    pub(crate) fn next(&mut self) -> io::Result<Option<WalRecord>> {
        let record = self.merge.next_through(self.through)?;
        let (clock, _) = self.merge.last();
        if record.is_none() && clock != self.through {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("the log ends at clock {clock}, before {}", self.through),
            ));
        }
        Ok(record)
    }
}

impl WalWriter {
    /// Leave the rows that the shard has not applied again to the next
    /// start. False when there are none.
    pub(crate) fn leave_rows_for_the_next_start(&mut self) -> bool {
        if let Some(kept) = self.kept.as_mut() {
            kept.stay = true;
        }
        self.kept.is_some()
    }

    /// Keep every record of this log over the end of the process. The shard has `rows` rows.
    pub(crate) fn keep_for_the_next_start(&mut self, rows: u64) -> io::Result<()> {
        if self.leave_rows_for_the_next_start() {
            return Ok(());
        }
        self.flush()?;
        self.check_takes_records()?;
        let note = Note {
            clock: self.high_watermark(),
            crc32: self.last_crc,
        };
        if let Err(error) = write_note(&self.dir, &note) {
            self.trouble.began(&self.dir, "leave a note in", &error);
            let stands = read_note(&self.dir);
            self.noted.maybe_more = !stands.is_ok_and(|it| it.is_none_or(|it| it != note));
            return Err(error);
        }
        self.noted = Noted {
            rows,
            clock: note.clock,
            maybe_more: false,
        };
        Ok(())
    }

    /// Up to which of its rows the shard has them in the note that stands, whatever it seals.
    pub(crate) fn noted_rows(&self) -> u64 {
        self.noted.rows
    }

    /// Up to which clock the next start has the records of this log if the catalog seals
    /// `sealed_rows` rows then, and whether it can have later ones: those before a flush
    /// marker that no sync has confirmed.
    pub(crate) fn clock_of_the_next_start(&self, sealed_rows: u64) -> (u64, bool) {
        let (marked, maybe_more) = self.markers_for(sealed_rows);
        let marked = marked.unwrap_or(0).max(self.durable_clock());
        (marked.max(self.noted.clock), maybe_more)
    }

    /// Whether the next start can say what of this log it has: not if records of it are gone,
    /// and not if a note may stand or not.
    pub(crate) fn is_sure_of_its_rows(&self) -> bool {
        !self.noted.maybe_more && !self.cannot_log().is_some_and(|it| it.is_lost)
    }

    /// The rows of the last stop that the shard has not applied again yet.
    /// Until then the log takes no record: theirs are in it already, and
    /// what came between them would replay in another order.
    pub(crate) fn kept_rows(&self) -> Option<&KeptRows> {
        self.kept.as_ref()
    }

    /// Go on behind the kept rows, which the shard has applied. False when
    /// the process ends.
    pub(crate) fn rows_are_back(&mut self) -> bool {
        self.kept.take_if(|kept| !kept.stay);
        self.kept.is_none()
    }

    pub(super) fn hold_kept(&mut self, kept: Option<KeptRows>) {
        if let Some(kept) = &kept {
            self.last_crc = kept.crc32;
            self.noted.rows = kept.sealed_rows + kept.rows();
            self.noted.clock = kept.through;
        }
        self.kept = kept;
    }
}
