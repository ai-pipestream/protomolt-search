//! The durable shard flush: log before data, then each image in turn.

use super::*;

#[cfg(test)]
use crate::compaction::segment_staging_hook::{self, Point};

#[cfg(test)]
#[path = "seal_flush_tests.rs"]
mod tests;

/// Refuse an exact-vector sidecar whose shape disagrees with the rows it rescores.
fn check_exact_sidecar_shape(guard: &ShardState) -> Result<(), Status> {
    if let Some(exact) = guard.exact_vectors.as_ref() {
        if let Some(index) = guard.index.as_ref() {
            if exact.len() != index.len() || exact.dim() != index.dim_opt() {
                return Err(Status::failed_precondition(format!(
                    "exact-vector sidecar shape {:?}x{} does not match provider shape {:?}x{}",
                    exact.dim(),
                    exact.len(),
                    index.dim_opt(),
                    index.len()
                )));
            }
        } else if guard
            .bm25
            .as_ref()
            .is_some_and(|bm25| exact.len() != bm25.next_doc_id() as usize)
        {
            return Err(Status::failed_precondition(
                "exact-vector sidecar row count does not match product document rows",
            ));
        }
    }
    Ok(())
}

/// The segmented provider of a persisted shard; its vectors live only in
/// the catalog and its tail.
fn persisted_provider(guard: &ShardState) -> Result<Option<&SegmentedProvider>, Status> {
    match guard.index.as_ref() {
        None => Ok(None),
        Some(index) => index.as_segmented().map(Some).ok_or_else(|| {
            Status::internal("a persisted shard serves a vector index outside its segment catalog")
        }),
    }
}

/// Refuse to seal while the shard's vectors are outside its catalog: the
/// segment would hold the documents alone and could never take the vectors.
pub(super) fn check_vectors_can_seal(guard: &ShardState) -> Result<(), Status> {
    if matches!(guard.bm25, Some(Bm25Shard::Segmented(_))) {
        persisted_provider(guard)?;
    }
    Ok(())
}

/// With no rows, no sealed image carries the provider state: persist the
/// empty tail, and the same over rows of documents alone, so a reopen
/// retains its dimension and calibration, also after a compaction that
/// left no row.
fn write_empty_tail(guard: &ShardState, vector_path: &Path) -> Result<(), Status> {
    if let Some(provider) = persisted_provider(guard)? {
        let set = provider.snapshot();
        let sealed_vectors = (0..set.len()).any(|i| set.vector(i).is_some());
        if provider.tail().is_empty() && !sealed_vectors {
            provider
                .tail()
                .write(vector_path)
                .map_err(|e| Status::internal(format!("write {}: {e}", vector_path.display())))?;
        }
    }
    Ok(())
}

/// Adopt the sealed exact-vector view once the tail is sealed. Writes
/// accepted during the seal remain in the private tail: the catalog
/// durably owns the sealed prefix, and `files_current` keeps a snapshot
/// from exporting the newer tail.
fn adopt_sealed_exact_vectors(guard: &mut ShardState) -> Result<(), Status> {
    let Some(provider) = persisted_provider(guard)? else {
        return Ok(());
    };
    if !provider.tail().is_empty() || provider.frozen().is_some() {
        return Ok(());
    }
    let dim = provider
        .tail()
        .dim_opt()
        .ok_or_else(|| Status::internal("segmented provider has no dimension"))?;
    let exact = ExactVectorStore::from_segments(provider.snapshot(), dim)
        .map_err(|error| Status::internal(format!("sealed exact-vector view: {error}")))?;
    guard.exact_vectors = Some(exact);
    Ok(())
}

/// The durable row prefix: rows the sealed catalog owns, never the
/// volatile heap tail. A frozen-but-unpublished part is not durable
/// either, so its base bounds the prefix while one exists.
pub(in crate::node) fn sealed_rows(guard: &ShardState) -> u64 {
    match guard.bm25.as_ref() {
        Some(Bm25Shard::Segmented(shard)) => u64::from(
            shard
                .frozen()
                .map_or_else(|| shard.tail_base(), |(base, _, _)| base),
        ),
        _ => match guard.index.as_ref().and_then(VectorIndex::as_segmented) {
            Some(provider) => provider
                .frozen()
                .map_or_else(|| provider.tail_base(), |(base, _, _)| base)
                as u64,
            None => physical_rows(guard),
        },
    }
}

/// Write the tombstones over the sealed prefix only. Sizing the file to
/// every physical row would claim unsealed tail rows the catalog and the
/// truncated WAL cannot recreate after a crash, and reopen would then
/// refuse the overlay forever. Tail tombstones stay in memory (and in
/// the WAL) until their rows seal, and so does a tombstone logged after
/// the flush marker in force: a reopen would cut its record.
fn persist_live_docs(
    guard: &mut ShardState,
    live_docs_path: &Path,
    slot_offset: u64,
) -> Result<(), Status> {
    let sealed = sealed_rows(guard);
    let durable = super::seal_fence::durable_live_docs(guard, slot_offset);
    // `write` masks and bounds the bitmap to `sealed` words itself
    // without mutating the in-memory overlay, so no sliced copy.
    let _ = durable
        .as_ref()
        .unwrap_or(&guard.live_docs)
        .write(live_docs_path, sealed)
        .map_err(|e| Status::internal(format!("write {}: {e}", live_docs_path.display())))?;
    Ok(())
}

/// A flush that seals every row it finds fences every delete logged
/// before it; one that did not must not report them flushed. A cutover's
/// closing flush reports nothing new, and refuses only for a delete an
/// earlier flush reported: until it commits, the generation the cutover
/// replaced still holds that delete behind its own durable point.
fn refuse_a_stranded_tombstone(
    guard: &ShardState,
    mode: TailSeal,
    logged_before: u64,
) -> Result<(), Status> {
    let through = match (mode, guard.wal.as_ref()) {
        (TailSeal::Deferred, Some(wal)) => wal.acknowledged_clock(),
        _ => logged_before,
    };
    if super::seal_fence::strands_a_tombstone_through(guard, through) {
        return Err(Status::failed_precondition(
            "a delete logged before this flush follows a row the flush could not seal, so a \
             crash would bring the deleted row back; flush again once that row is complete",
        ));
    }
    Ok(())
}

/// A cutover or a snapshot install that swapped the log while the flush
/// ran leaves it with a watermark from the generation it synced. Clocks
/// start over in each generation, so the flush can neither report
/// deletes durable through that watermark nor commit what the swap left
/// pending.
fn refuse_a_swapped_log(guard: &ShardState, synced: Option<u64>) -> Result<(), Status> {
    let live = guard.wal.as_ref().map(WalWriter::generation);
    if live.is_some() && live != synced {
        return Err(Status::aborted(
            "the log moved to a new generation while this flush ran; retry",
        ));
    }
    Ok(())
}

/// Whether every row the shard holds is sealed: nothing in the tail and
/// no frozen part waiting on its publication, on either leg.
fn tail_is_clear(guard: &ShardState) -> bool {
    !matches!(guard.bm25.as_ref(), Some(Bm25Shard::Segmented(shard))
        if shard.tail().next_doc_id() != 0 || shard.frozen().is_some())
        && !guard
            .index
            .as_ref()
            .and_then(VectorIndex::as_segmented)
            .is_some_and(|provider| !provider.tail().is_empty() || provider.frozen().is_some())
}

impl NodeServiceImpl {
    /// The `Flush` call: persist the index to its configured path, if any.
    /// Its caller says that every row is as it is meant to be, so documents
    /// that have no vectors by now are sealed without them.
    pub fn flush_index(&self) -> Result<FlushResponse, Status> {
        self.flush_index_with(TailSeal::Any)
    }

    /// The flush that closes a compaction cutover: a tail caught between a
    /// row's documents and its vectors stays in place for the next flush.
    /// It refuses, and leaves the cutover pending, only when that tail
    /// keeps a delete an earlier flush reported from becoming durable.
    pub(crate) fn flush_closing_cutover(&self) -> Result<FlushResponse, Status> {
        self.flush_index_with(TailSeal::Deferred)
    }

    /// The flush a reader of the log starts, so that whole rows reach the
    /// log's durable part. Nobody asked for it on the shard's own behalf: a
    /// row that lacks its vector stays open, and no delete is reported.
    pub(in crate::node) fn flush_whole_rows(&self) -> Result<(), Status> {
        self.flush_index_with(TailSeal::Deferred).map(|_| ())
    }

    /// The flush ahead of a snapshot export, which copies sealed rows only
    /// and refuses while one is still open.
    pub(in crate::node) fn flush_for_export(&self) -> Result<(), Status> {
        self.flush_index_with(TailSeal::Aligned).map(|_| ())
    }

    /// The flush of an orderly shutdown, and how many rows it had to leave.
    /// A row that lacks its vector goes with the process, as after a crash:
    /// sealed as it is, it would end vector ingest on the shard for good. A
    /// shard that has not held one vector keeps its documents. They may be
    /// all it was to hold, and there is nothing else on it to lose.
    pub fn flush_before_exit(&self) -> Result<(FlushResponse, u64), Status> {
        let holds_vectors = {
            let guard = read_shard(&self.state);
            let provider = guard.index.as_ref().and_then(VectorIndex::as_segmented);
            provider.is_some_and(|provider| {
                let set = provider.snapshot();
                !provider.tail().is_empty() || (0..set.len()).any(|i| set.vector(i).is_some())
            })
        };
        let mode = match holds_vectors {
            true => TailSeal::Deferred,
            false => TailSeal::Any,
        };
        let flushed = self.flush_index_with(mode)?;
        let guard = read_shard(&self.state);
        let left = match self.config.index_path {
            Some(_) => physical_rows(&guard).saturating_sub(sealed_rows(&guard)),
            None => 0,
        };
        Ok((flushed, left))
    }

    fn flush_index_with(&self, mode: TailSeal) -> Result<FlushResponse, Status> {
        let Some(config_path) = self.config.index_path.clone() else {
            return self.flush_unpersisted();
        };
        let (generation, acknowledged) = self.sync_wal_before_images()?;
        #[cfg(test)]
        segment_staging_hook::run_in_flush(Point::FlushSynced, self, &config_path)?;
        // The seal writes its segment with the lock free (see `seal_tail_with`);
        // the sidecar writes below hold it.
        let mut sealed = self.seal_tail_with(mode)?;
        // A part a failed seal left frozen went first, under a marker older
        // than this flush; the rows behind it seal now, so no delete this
        // flush acknowledges stays past the durable point.
        if sealed && self.strands_a_tombstone_through(acknowledged) {
            sealed |= self.seal_tail_with(mode)?;
        }
        #[cfg(test)]
        segment_staging_hook::run_in_flush(Point::FlushSealed, self, &config_path)?;
        let mut guard = write_shard(&self.state);
        guard.check_catalog_publication()?;
        // The seal checked under a lock it has since dropped; a cutover may
        // have left its marker in between, and this lock covers the ack.
        self.check_no_stranded_marker(&guard)?;
        refuse_a_swapped_log(&guard, generation)?;
        let num_vectors = guard.index.as_ref().map_or(0, |i| i.len() as u64);
        let num_documents = guard.bm25.as_ref().map_or(0, |b| b.doc_count());
        // The sealed view comes first: a documents-only segment holds
        // provider rows the tail's exact store never saw, and the view
        // covers them; the check then sees the store the shard serves.
        adopt_sealed_exact_vectors(&mut guard)?;
        check_exact_sidecar_shape(&guard)?;
        write_empty_tail(&guard, &config_path)?;
        let (clear, rows) = (tail_is_clear(&guard), sealed_rows(&guard));
        super::seal_fence::mark_flushed(&mut guard, clear, rows)?;
        refuse_a_stranded_tombstone(&guard, mode, acknowledged)?;
        persist_live_docs(
            &mut guard,
            &live_docs_sidecar_path(&config_path),
            self.config.slot_offset,
        )?;
        let written = sealed
            || guard.index.is_some()
            || guard.exact_vectors.is_some()
            || guard.bm25.is_some();
        self.complete_flush(&mut guard)?;
        if mode != TailSeal::Deferred {
            super::seal_fence::acknowledge_through(&mut guard, acknowledged);
        }
        Ok(FlushResponse {
            path: config_path.display().to_string(),
            num_vectors,
            num_documents,
            written,
        })
    }

    /// A shard with no index path prepares its in-memory image and writes nothing.
    fn flush_unpersisted(&self) -> Result<FlushResponse, Status> {
        let mut guard = write_shard(&self.state);
        if let Some(index) = guard.index.as_mut() {
            if index.as_segmented().is_none() {
                index
                    .prepare()
                    .map_err(|e| Status::internal(format!("prepare index: {e}")))?;
            }
        }
        Ok(FlushResponse {
            path: String::new(),
            num_vectors: guard.index.as_ref().map_or(0, |i| i.len() as u64),
            num_documents: guard.bm25.as_ref().map_or(0, |b| b.doc_count()),
            written: false,
        })
    }

    /// Log before data: fsync the WAL BEFORE the index images are
    /// written, so a crash between the two leaves the log a superset
    /// of the on-disk indexes — never the reverse. An index image
    /// whose records the log lost would silently drop those records
    /// from every future replay (reshard, recovery). Returns the log's
    /// generation and its watermark: what this flush acknowledges.
    fn sync_wal_before_images(&self) -> Result<(Option<u64>, u64), Status> {
        let mut guard = write_shard(&self.state);
        guard.check_catalog_publication()?;
        // A shard built with `NodeServiceImpl::new` has no catalog until its
        // first document; a flush opens it so vectors seal into segments.
        self.ensure_bm25_builder(&mut guard)?;
        let Some(wal) = guard.wal.as_mut() else {
            return Ok((None, 0));
        };
        wal.flush()
            .map_err(|e| Status::internal(format!("wal fsync {}: {e}", wal.dir().display())))?;
        Ok((Some(wal.generation()), wal.high_watermark()))
    }

    fn strands_a_tombstone_through(&self, clock: u64) -> bool {
        super::seal_fence::strands_a_tombstone_through(&read_shard(&self.state), clock)
    }

    /// Complete a pending compaction cutover and record whether the files
    /// now hold everything the shard serves.
    fn complete_flush(&self, guard: &mut ShardState) -> Result<(), Status> {
        // Finalize any pending compaction cutover now that its images are
        // durable. Retain ownership on error so publication and export
        // remain fenced even if the marker has disappeared.
        if let Some(pending) = guard.pending_compaction.as_mut() {
            pending
                .complete()
                .map_err(|e| Status::internal(format!("complete compaction cutover: {e}")))?;
            guard.pending_compaction = None;
        }
        if let Some(notify) = &self.flush_notify {
            notify.notify_one();
        }
        // Writes arriving while the frozen segment was being written may
        // occupy a new tail. They require another flush before snapshot copy.
        guard.files_current = tail_is_clear(guard);
        Ok(())
    }
}
