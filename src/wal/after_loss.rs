//! The next log of a shard that gave one up and went on without it.
//!
//! What the shard did in the meantime is in no log, so it can't go on in the lost one. It
//! gets a new one over the rows that it has. Copies of the shard stand in the lost log
//! still, and may lay an image of this shard over their own rows only if that image has
//! everything they have. So the new log names the lost one ([`WalManifest::took_in`]), but
//! only up to where the shard's files show each of its records.

use std::io;
use std::path::Path;

use serde::{Deserialize, Serialize};

use super::hand_over::put_in_place;
use super::layout::{gen_dir, NewestGen};
use super::manifest::{check_manifest_tables, new_log_id, read_manifest, EarlierLog, WalManifest};
use super::merge::Merge;
use super::tail::generation_files;
use super::writer::WalWriter;
use crate::pb::wal::{wal_record, FlushMarker, LoggedBinding, WalRecord};
use crate::pb::AddDocumentsRequest;

/// The log before this one, which the shard gave up (`WalManifest::after_loss`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AfterLoss {
    /// The name of its folder.
    pub folder: String,
    /// Nothing if its manifest can't be read.
    #[serde(default)]
    pub log_id: String,
    /// The shard has its records up to this clock.
    pub shown_through: u64,
    /// Whether that is all of them.
    pub is_whole: bool,
}

/// What the files of a shard hold, to compare a lost log with. A row that can't be read is
/// not there.
pub trait HeldRows {
    /// Whether rows can have changed their numbers since the shard began.
    fn is_renumbered(&self) -> bool;
    /// Whether row `slot` is the one that `document` was stored as.
    fn has_document(&mut self, slot: u64, document: &AddDocumentsRequest) -> bool;
    /// Whether row `slot` has exactly this vector.
    fn has_vector(&mut self, slot: u64, vector: &[f32]) -> bool;
    fn is_deleted(&self, slot: u64) -> bool;
    /// Every row that is deleted.
    fn deleted(&self) -> io::Result<Vec<u64>>;
    fn is_bound_by(&self, binding: &LoggedBinding) -> bool;
}

/// Of a shard whose files nobody has looked at.
pub struct Unknown;

impl HeldRows for Unknown {
    fn is_renumbered(&self) -> bool {
        true
    }

    fn has_document(&mut self, _: u64, _: &AddDocumentsRequest) -> bool {
        false
    }

    fn has_vector(&mut self, _: u64, _: &[f32]) -> bool {
        false
    }

    fn is_deleted(&self, _: u64) -> bool {
        false
    }

    fn deleted(&self) -> io::Result<Vec<u64>> {
        Ok(Vec::new())
    }

    fn is_bound_by(&self, _: &LoggedBinding) -> bool {
        false
    }
}

/// How much of a lost log a shard has.
#[derive(Default)]
struct Shown {
    /// The clock of the last record before the first one that the shard doesn't have.
    through: u64,
    /// Whether that is the last one of the log.
    is_whole: bool,
    /// Records up to there that the shard's files miss although every row is there: the
    /// next log says them again.
    again: Vec<wal_record::Op>,
}

/// A lost log that is compared with the shard, record by record.
struct Comparison<'a> {
    slot_offset: u64,
    /// The rows of the shard.
    sealed_rows: u64,
    held: &'a mut dyn HeldRows,
    documents: u64,
    vectors: u64,
    again: Vec<wal_record::Op>,
}

impl Comparison<'_> {
    /// Whether the shard has what `record` says, or will have it once the next log has said
    /// it again.
    fn has(&mut self, record: WalRecord) -> bool {
        let Some(op) = record.op else {
            return false;
        };
        match &op {
            wal_record::Op::AddDocuments(add) => {
                let next = self.slot_offset + self.documents;
                add.first_id == next && add.documents.iter().all(|it| self.has_document(it))
            }
            wal_record::Op::AddVectors(add) => {
                let next = self.slot_offset + self.vectors;
                let batch = add.batch.as_ref().filter(|batch| {
                    let dim = batch.dim as usize;
                    dim > 0 && batch.vectors.len().is_multiple_of(dim)
                });
                batch.is_some_and(|batch| {
                    let mut vectors = batch.vectors.chunks_exact(batch.dim as usize);
                    add.first_id == next && vectors.all(|it| self.has_vector(it))
                })
            }
            wal_record::Op::DeleteDocument(delete) => self.has_retired(delete.doc_id),
            wal_record::Op::Replacement(replacement) => self.has_retired(replacement.old_doc_id),
            wal_record::Op::Bind(binding) => {
                // Rows of a shard that isn't bound so are not the ones that follow here.
                let is_bound = self.held.is_bound_by(binding);
                if !is_bound && self.sealed_rows == 0 {
                    self.again.push(op);
                }
                is_bound || self.sealed_rows == 0
            }
            // It can't have sealed more than there was.
            wal_record::Op::Flush(marker) => marker.sealed_rows <= self.documents.max(self.vectors),
            // Whose rows follow is no row. The next log doesn't say it: without some of the rows
            // it can't tell what the shard has of a call.
            wal_record::Op::Snapshot(_) | wal_record::Op::WriteCall(_) => true,
        }
    }

    fn has_document(&mut self, document: &AddDocumentsRequest) -> bool {
        let slot = self.documents;
        self.documents += 1;
        self.held.has_document(slot, document)
    }

    fn has_vector(&mut self, vector: &[f32]) -> bool {
        let slot = self.vectors;
        self.vectors += 1;
        self.held.has_vector(slot, vector)
    }

    /// A row that is live can be one that was written again after the loss, so nobody
    /// retires it for a delete that only the lost log has.
    fn has_retired(&self, id: u64) -> bool {
        let rows = self.documents.max(self.vectors);
        let slot = id.checked_sub(self.slot_offset);
        slot.is_some_and(|slot| slot < rows && self.held.is_deleted(slot))
    }
}

/// Compare the log in `dir` with the shard. Of a log that began over rows nobody knows
/// which ones they were, so nothing is shown.
fn compare(dir: &Path, manifest: &WalManifest, sealed_rows: u64, held: &mut dyn HeldRows) -> Shown {
    if manifest.started_over() > 0 || held.is_renumbered() {
        return Shown::default();
    }
    let files = generation_files(dir).and_then(Merge::open_damaged);
    let Ok(mut log) = files else {
        return Shown::default();
    };
    let mut comparison = Comparison {
        slot_offset: manifest.slot_offset,
        sealed_rows,
        held,
        documents: 0,
        vectors: 0,
        again: Vec::new(),
    };
    let mut through = 0;
    // Nothing that is read after the first difference counts.
    while let Ok(Some(record)) = log.next_through(u64::MAX) {
        let said = comparison.again.len();
        if !comparison.has(record) {
            comparison.again.truncate(said);
            return Shown {
                through,
                is_whole: false,
                again: comparison.again,
            };
        }
        (through, _) = log.last();
    }
    Shown {
        through,
        is_whole: log.is_at_the_end(),
        again: comparison.again,
    }
}

/// The logs that a shard has every record of if it has those of `lost` up to `clock`.
fn logs_up_to(lost: &WalManifest, clock: u64) -> Vec<EarlierLog> {
    let taken = lost.took_in.iter().filter(|log| log.clock <= clock);
    let own = lost.earlier.iter().map(|log| EarlierLog {
        log_id: log.log_id.clone(),
        end_clock: log.end_clock.min(clock),
    });
    let last = EarlierLog {
        log_id: lost.log_id.clone(),
        end_clock: clock,
    };
    taken
        .map(EarlierLog::from)
        .chain(own)
        .chain([last])
        .collect()
}

/// Begin the log after `lost` over the `sealed_rows` that the shard's catalog has. `None` if
/// another node that opens the shard has begun it. The files of the lost log stay as they
/// are.
pub(super) fn begin_after(
    wal_dir: &Path,
    lost: &NewestGen,
    sealed_rows: u64,
    fresh: &WalManifest,
    held: &mut dyn HeldRows,
) -> io::Result<Option<WalWriter>> {
    let old = read_manifest(&lost.dir).ok();
    if let Some(old) = &old {
        check_manifest_tables(old, fresh)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    }
    let shown = old.as_ref().map_or_else(Shown::default, |old| {
        compare(&lost.dir, old, sealed_rows, held)
    });
    let mut manifest = fresh.clone();
    manifest.generation = lost.generation + 1;
    // The name of the shard comes with all of its rows only: without some of them, a copy
    // that has them must not be taken for one that is behind.
    let old = old.unwrap_or_else(|| fresh.clone());
    manifest.first_log_id = match shown.is_whole {
        true => old.first_log_id.clone(),
        false => String::new(),
    };
    let staging = wal_dir.join(format!("next-{}", new_log_id()?));
    let mut log = WalWriter::create(&staging, manifest)?;
    let own = log.log_id().to_string();
    if !shown.is_whole && sealed_rows == 0 {
        log.take_name(&own)?;
    }
    let folder = lost.dir.file_name().unwrap_or_default();
    log.note_loss(AfterLoss {
        folder: folder.to_string_lossy().into_owned(),
        log_id: old.log_id.clone(),
        shown_through: shown.through,
        is_whole: shown.is_whole,
    })?;
    log.say_again(shown.again, sealed_rows)?;
    if shown.is_whole || shown.through > 0 {
        log.takes_in(logs_up_to(&old, shown.through))?;
    }
    eprintln!(
        "wal: {} was given up, and the shard went on without a log; it goes on in generation \
         {} over the {sealed_rows} rows it has. They have {} of the lost log, up to clock {}",
        lost.dir.display(),
        lost.generation + 1,
        if shown.is_whole { "all" } else { "a part" },
        shown.through
    );
    let begun = put_in_place(&mut log, &gen_dir(wal_dir, lost.generation + 1))?;
    let _ = std::fs::remove_dir_all(&staging);
    Ok(begun.then_some(log))
}

impl WalWriter {
    fn note_loss(&mut self, loss: AfterLoss) -> io::Result<()> {
        let mut manifest = self.manifest.clone();
        manifest.after_loss = Some(loss);
        super::manifest::write_manifest(&self.dir, &manifest)?;
        self.manifest = manifest;
        Ok(())
    }

    /// Begin with `ops`, of rows that the catalog has sealed, as the durable part of this
    /// log. The node that opens it retires the rows that they retire.
    pub(super) fn say_again(
        &mut self,
        ops: Vec<wal_record::Op>,
        sealed_rows: u64,
    ) -> io::Result<()> {
        let retired = ops.iter().filter_map(super::recover::retired_by).collect();
        if !ops.is_empty() {
            for op in ops {
                self.append(op)?;
            }
            self.append(wal_record::Op::Flush(FlushMarker { sealed_rows }))?;
        }
        self.flush()?;
        self.flush_marker_in_force(sealed_rows);
        self.fence.retires(retired);
        Ok(())
    }
}
