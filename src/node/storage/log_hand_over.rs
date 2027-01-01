//! A shard whose log is lost while it runs goes on in the next one.
//!
//! The rows are in memory, so nothing is missing. The shard takes no write, seals what it
//! has, and then a log over those rows takes the place of the lost one (`wal::NextLog`).

use tonic::Status;

use super::seal::{sealable_rows, TailSeal, TailSealer};
use super::sealed_rows::sealed_rows;
use crate::node::*;

/// Seals until every row is in the catalog: a part that an earlier seal left goes first.
const SEALS: usize = 3;

fn failed(what: &str, error: &std::io::Error) -> Status {
    Status::unavailable(format!("{what}: {error}"))
}

impl TailSealer {
    /// Give the shard its next log if the one it has is lost. After an error it can be tried
    /// again. False if there is nothing to do, and while the shard has rows that can't be
    /// sealed.
    pub(super) fn hand_log_over(&self) -> Result<bool, Status> {
        if !self.begin_next_log()? {
            return Ok(false);
        }
        for _ in 0..SEALS {
            if !self.seal_tail_with(TailSeal::Deferred)? {
                break;
            }
        }
        let _no_seal = self.seal_lock.lock().expect("seal lock poisoned");
        let mut slot = self.next_log.lock().expect("next log lock poisoned");
        let mut guard = write_shard(&self.state);
        guard.check_catalog_publication()?;
        self.check_no_stranded_marker(&guard)?;
        let rows = (sealed_rows(&guard), physical_rows(&guard));
        let next = (slot.take()).filter(|next| {
            guard.wal.as_ref().is_some_and(|log| next.follows(log))
                && rows == (next.rows, next.rows)
        });
        let Some(next) = next else {
            return Err(Status::unavailable(
                "the shard has rows that are not sealed",
            ));
        };
        let next = slot.insert(next);
        next.put_in_place()
            .map_err(|error| failed("put the next log in its place", &error))?;
        let mut log = slot.take().map(wal::NextLog::into_log);
        if let (Some(log), Some(lost)) = (log.as_mut(), guard.wal.as_ref()) {
            // A stream can have its place here and no row yet.
            log.take_next_call(lost);
        }
        guard.wal = log;
        eprintln!(
            "wal: {} has a new log with every row of the lost one; copies of it get an image",
            self.name()
        );
        Ok(true)
    }

    /// Have the next log written. False without a lost log, and while the shard has rows
    /// that can't be sealed.
    pub(super) fn begin_next_log(&self) -> Result<bool, Status> {
        let _no_seal = self.seal_lock.lock().expect("seal lock poisoned");
        let mut slot = self.next_log.lock().expect("next log lock poisoned");
        let mut guard = write_shard(&self.state);
        let trouble = guard.wal.as_ref().and_then(WalWriter::cannot_log);
        if !trouble.is_some_and(|it| it.is_lost)
            || guard.pending_compaction.is_some()
            || sealable_rows(&guard).is_none()
        {
            return Ok(false);
        }
        let vectors = guard.index.as_ref().map_or(0, |it| it.len() as u64);
        let rows = physical_rows(&guard);
        let bind = ShardState::bind_record_over(guard.mapped_binding.as_ref(), rows);
        let deletes = self.deletes_of_the_log(&guard)?;
        let log = guard.wal.as_mut().expect("its trouble was read");
        // One that an earlier try wrote stays: a stop may need it for the rows that this one
        // has sealed.
        if !(slot.as_ref()).is_some_and(|next| next.follows(log) && next.rows == rows) {
            let begun = log.begin_next((vectors, rows), bind.into_iter().chain(deletes).collect());
            *slot = Some(begun.map_err(|error| failed("write the next log", &error))?);
        }
        Ok(true)
    }

    /// The deletes that the log has to say, as records.
    fn deletes_of_the_log(&self, guard: &ShardState) -> Result<Vec<wal_record::Op>, Status> {
        let delete = |row| LoggedDeleteDocument {
            doc_id: self.config.slot_offset + row,
        };
        let missing = self.deletes_the_files_miss(guard)?;
        Ok((missing.into_iter())
            .map(|row| wal_record::Op::DeleteDocument(delete(row)))
            .collect())
    }

    /// The deleted rows that are live in the shard's files: a seal leaves the deletes of
    /// older rows to the log.
    pub(super) fn deletes_the_files_miss(&self, guard: &ShardState) -> Result<Vec<u64>, Status> {
        let path = self.config.index_path.as_ref();
        let path = live_docs_sidecar_path(path.expect("a log has a path"));
        let kept = LiveDocs::open_if_present(&path)
            .map_err(|error| failed("read the deletes that are kept", &error))?;
        let mut kept = kept.unwrap_or_default();
        if let Some(Bm25Shard::Segmented(shard)) = guard.bm25.as_ref() {
            (shard.snapshot().merge_tombstones(&mut kept)).map_err(Status::unavailable)?;
        }
        Ok((0..physical_rows(guard))
            .filter(|row| guard.live_docs.is_deleted(*row as usize))
            .filter(|row| !kept.is_deleted(*row as usize))
            .collect())
    }
}
