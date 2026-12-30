//! Synchronized shard state, stats-epoch guards, and runtime-safe lock helpers.

use crate::node::*;

mod as_of;
mod parents;
mod reads;
mod rows_history;
pub(in crate::node) use self::as_of::{AsOf, RowsRead};
pub(crate) use self::parents::{KeptParents, ParentMap};
pub(in crate::node) use self::reads::VectorRead;
pub(crate) use self::rows_history::RowsHistory;

/// Corpus shares after tombstones and the mandatory document view.
pub(in crate::node) fn live_field_stats(
    index: &dyn Bm25Index,
    terms: &[String],
    live_docs: &LiveDocs,
    slots: u32,
    visibility: Option<&crate::boolean_bits::Bits>,
) -> (u64, Vec<u32>) {
    if let Some(visibility) = visibility {
        let admitted =
            |slot: u32| !live_docs.is_deleted(slot as usize) && visibility.test(slot as usize);
        let total_doc_length = (0..slots)
            .filter(|slot| admitted(*slot))
            .map(|slot| u64::from(index.doc_length(slot)))
            .sum();
        let dfs = terms
            .iter()
            .map(|term| {
                let mut df = 0;
                index.for_each_doc_tf(term, &mut |doc, _| {
                    if admitted(doc) {
                        df += 1;
                    }
                });
                df
            })
            .collect();
        return (total_doc_length, dfs);
    }
    if !live_docs.has_deletes() {
        return (
            index.total_doc_length(),
            terms.iter().map(|term| index.df(term)).collect(),
        );
    }
    // Retain the unrestricted path's sparse tombstone length subtraction;
    // summing live lengths would fault in every mapped length page needlessly.
    let deleted_length: u64 = (0..slots)
        .filter(|slot| live_docs.is_deleted(*slot as usize))
        .map(|slot| u64::from(index.doc_length(slot)))
        .sum();
    let dfs = terms
        .iter()
        .map(|term| {
            let mut live_df = 0u32;
            index.for_each_doc_tf(term, &mut |doc, _tf| {
                if !live_docs.is_deleted(doc as usize) {
                    live_df += 1;
                }
            });
            live_df
        })
        .collect();
    (index.total_doc_length().saturating_sub(deleted_length), dfs)
}

pub(in crate::node) fn live_document_count(
    store: &Bm25Shard,
    live_docs: &LiveDocs,
    visibility: Option<&crate::boolean_bits::Bits>,
) -> u64 {
    if !live_docs.has_deletes() && visibility.is_none() {
        return store.doc_count();
    }
    let views: Vec<_> = (0..store.field_count())
        .map(|field| store.field_view(field))
        .collect();
    (0..store.next_doc_id())
        .filter(|slot| {
            !live_docs.is_deleted(*slot as usize)
                && visibility.is_none_or(|allow| allow.test(*slot as usize))
                && views.iter().any(|view| view.doc_length(*slot) > 0)
        })
        .count() as u64
}

pub(in crate::node) fn active_artifact_rows(guard: &ShardState) -> Vec<u64> {
    [
        guard.index.as_ref().map(|index| index.len() as u64),
        guard
            .bm25
            .as_ref()
            .map(|store| u64::from(store.next_doc_id())),
        guard.exact_vectors.as_ref().map(|store| store.len() as u64),
    ]
    .into_iter()
    .flatten()
    .filter(|rows| *rows != 0)
    .collect()
}

pub(crate) fn physical_rows(guard: &ShardState) -> u64 {
    active_artifact_rows(guard).into_iter().max().unwrap_or(0)
}

/// Synchronized shard state holding the vector index, BM25 store, tombstones,
/// WAL, and stats-epoch fence.
#[derive(Default)]
pub(crate) struct ShardState {
    pub(crate) index: Option<VectorIndex>,
    /// The empty image at the index path, as this process wrote it.
    pub(crate) empty_image: crate::node::storage::vector_state::EmptyImage,
    /// Row-major FP32 vectors aligned one-for-one with provider slots.
    pub(crate) exact_vectors: Option<ExactVectorStore>,
    /// Generation-bound multi-resolution rows swapped atomically on publication.
    pub(crate) multi_res_vectors: crate::multi_res::MultiResVectors,
    pub(crate) bm25: Option<Bm25Shard>,
    /// Generation tombstones shared by every lexical and vector read path.
    pub(crate) live_docs: LiveDocs,
    /// Write-ahead log (`<index path>.wal/`), or `None` when WAL is disabled.
    pub(crate) wal: Option<WalWriter>,
    /// Cached slot -> parent map for collapse scans (lineage parent_id
    /// per slot), bound to the version of the rows that supplied the lineage.
    pub(crate) parents: KeptParents,
    /// RAM authority for the mapped-plan identity every mapped stream must
    /// match; loaded on attach, recorded in WAL markers, persisted at flush.
    pub(crate) mapped_binding: Option<crate::postings::StoredBinding>,
    /// The vector field this shard declares when no mapped binding names one.
    pub(crate) vector_field: String,
    /// The embedding the node states for that field (`NodeConfig`); a mapped
    /// binding must carry the same one.
    pub(crate) vector_embedding: Option<crate::pb::VectorEmbedding>,
    /// Monotonic BM25 mutation counter enforced via `TermStats` claims; starts
    /// at 1 (`0` means no claim).
    pub(crate) stats_epoch: u64,
    /// The changes that removed rows or numbered them anew; see
    /// [`ShardState::rows_version`] and [`ShardState::rows_read`].
    pub(crate) rows_history: RowsHistory,
    /// True only after Flush persisted the current mutation state.
    pub(crate) files_current: bool,
    pub(crate) stats_incarnation: crate::stats_identity::StatsIncarnation,
    /// Compaction cutover awaiting its commit, which its closing flush runs
    /// and every later `Flush` retries; rolls back on restart until a Flush
    /// removes its marker.
    pub(crate) pending_compaction: Option<crate::compaction::PendingCommit>,
    /// Why the files are those of another image than the one served here. The
    /// next start has theirs, so nothing is written until then, neither to them
    /// nor to the one that goes.
    pub(crate) half_installed: Option<String>,
    /// What the rows outside every segment count for under the node's
    /// write memory.
    pub(crate) unsealed: UnsealedRows,
}

/// What an answer says of the rows it was read from: as
/// `SearchShardDone.rows_version`, this copy's lifetime, whose identity is
/// random, with the changes to its rows other than appends, and as
/// `rows_retired`, the rows gone since a version the start named.
#[derive(Clone, Debug, Default)]
pub(crate) struct RowsSeen {
    pub(crate) version: Vec<u8>,
    pub(crate) retired: Option<crate::pb::RowsRetired>,
}

impl ShardState {
    /// Refuse an index-direct write or an index-only snapshot on a
    /// source-managed index, which changes only through its owning source
    /// publication journal.
    pub(crate) fn check_index_owned_write(&self) -> Result<(), Status> {
        self.check_catalog_publication()?;
        if matches!(self.bm25.as_ref(), Some(Bm25Shard::Segmented(shard))
            if shard.snapshot().manifest().source_owner.is_some()
                || shard.catalog().snapshot().manifest().source_owner.is_some())
        {
            return Err(Status::failed_precondition("source-managed index requires its owning source publication journal; index-direct mutation and index-only snapshots are unavailable"));
        }
        Ok(())
    }

    /// Refuse to write files that another image has the place of by now
    /// ([`Self::half_installed`]).
    pub(crate) fn check_not_half_installed(&self) -> Result<(), Status> {
        self.half_installed.as_ref().map_or(Ok(()), |reason| {
            Err(Status::failed_precondition(format!(
                "the install of another image stopped half way ({reason}); a restart of the node \
                 ends it"
            )))
        })
    }

    pub(in crate::node) fn check_catalog_publication(&self) -> Result<(), Status> {
        self.check_not_half_installed()?;
        if let Some(reason) = self
            .pending_compaction
            .as_ref()
            .and_then(|commit| commit.uncertainty())
        {
            return Err(Status::failed_precondition(format!(
                "active compaction is pending its closing flush: {reason}"
            )));
        }
        if matches!(self.bm25.as_ref(), Some(Bm25Shard::Segmented(shard))
            if shard.catalog().publication_is_uncertain())
        {
            return Err(Status::failed_precondition(
                "segment publication is uncertain; reopen for recovery before flushing or sealing",
            ));
        }
        Ok(())
    }

    /// Never wrap a mutation version into one a coordinator may still hold.
    /// For a change that may remove rows or number them anew.
    pub(crate) fn advance_stats_epoch(&mut self) {
        self.advance_stats_epoch_keeping_rows();
        self.advance_rows_revision();
    }

    pub(crate) fn advance_rows_revision(&mut self) {
        if !self.rows_history.renumber() {
            self.start_rows_history_anew();
        }
    }

    /// As [`Self::advance_stats_epoch`], for a change that took the rows
    /// `ids` out and left every other row live and under its id.
    pub(crate) fn advance_stats_epoch_retiring(&mut self, ids: &[u64]) {
        self.advance_stats_epoch_keeping_rows();
        self.advance_rows_revision_retiring(ids);
    }

    /// As [`Self::advance_rows_revision`], for a change that took the rows
    /// `ids` out and left every other row live and under its id.
    pub(crate) fn advance_rows_revision_retiring(&mut self, ids: &[u64]) {
        if !self.rows_history.retire(ids) {
            self.start_rows_history_anew();
        }
    }

    /// The count of changes has run out: begin another lifetime.
    fn start_rows_history_anew(&mut self) {
        self.stats_incarnation = Default::default();
        self.rows_history = RowsHistory::default();
    }

    /// What a scan under this guard reads, as `SearchShardDone.rows_version`
    /// states it: this copy's lifetime, whose identity is random, and the
    /// changes to its rows other than appends.
    pub(crate) fn rows_version(&self) -> Result<Vec<u8>, Status> {
        let mut version = self.stats_incarnation.bytes()?;
        version.extend_from_slice(&self.rows_history.revision().to_le_bytes());
        Ok(version)
    }

    /// The rows a scan under this guard reads, and which of the rows a scan
    /// read at `since`, an earlier answer's version, have gone.
    pub(crate) fn rows_read(&self, since: &[u8]) -> Result<RowsSeen, Status> {
        let lifetime = self.stats_incarnation.bytes()?;
        let retired = since
            .strip_prefix(lifetime.as_slice())
            .and_then(|revision| Some(u64::from_le_bytes(revision.try_into().ok()?)))
            .and_then(|revision| self.rows_history.retired_since(revision))
            .map(|ids| crate::pb::RowsRetired {
                vector_ids: ids.collect(),
            });
        let mut version = lifetime;
        version.extend_from_slice(&self.rows_history.revision().to_le_bytes());
        Ok(RowsSeen { version, retired })
    }

    /// The state of everything a read under this guard sees, appended rows
    /// included, as `ShardLegsResponse.data_version` states it.
    pub(crate) fn data_version(&self) -> Result<Vec<u8>, Status> {
        let mut version = self.stats_incarnation.bytes()?;
        version.extend_from_slice(&self.stats_epoch.to_le_bytes());
        Ok(version)
    }

    /// As [`Self::advance_stats_epoch`], for a change that leaves every row
    /// it finds live and under its id: an append, or a seal.
    pub(crate) fn advance_stats_epoch_keeping_rows(&mut self) {
        self.files_current = false;
        if let Some(next) = self.stats_epoch.checked_add(1) {
            self.stats_epoch = next;
        } else {
            self.stats_incarnation = Default::default();
            self.stats_epoch = 1;
        }
    }

    /// Whether every row this state serves carries the colocation proof (it
    /// names no lineage parent or arrived with a routing key): a persisted
    /// shard whose sealed segments, frozen part and tail all carry it. A
    /// shard without a segment catalog proves nothing. A scan reads it under
    /// its own guard, so the answer covers every row it could score. Nor does
    /// one that lacks rows it is bringing back: their parents are unknown.
    pub(crate) fn parents_colocated(&self) -> bool {
        self.rows_in_the_log().is_none()
            && matches!(self.bm25.as_ref(),
                Some(Bm25Shard::Segmented(shard)) if shard.parents_colocated())
    }

    /// Enforce a scoring request's stats-epoch claim (see
    /// `Bm25QueryRequest.expected_stats_epoch`). Must be called under
    /// the same guard the scoring reads through — checking on one guard
    /// acquisition and scoring on another would leave a gap an ingest
    /// commit can slip into.
    pub(in crate::node) fn check_stats_epoch(
        &self,
        expected: u64,
        incarnation: &[u8],
    ) -> Result<(), Status> {
        self.stats_incarnation
            .check(self.stats_epoch, expected, incarnation)
    }
}

impl ShardState {
    /// Materializes a single-pass [`crate::pb::RerankCandidatePayload`] (stored
    /// document text, lineage, and stored sentence spans) for `local_slot` under
    /// the caller's existing shard read guard, avoiding any Stage-2
    /// `GetDocuments` round-trip.
    pub(crate) fn rerank_candidate_for(
        &self,
        local_slot: u32,
    ) -> Option<crate::pb::RerankCandidatePayload> {
        if self.live_docs.is_deleted(local_slot as usize) {
            return None;
        }
        let store = self.bm25.as_ref()?.as_index();
        let text = store.text(local_slot)?;
        let lineage = store.lineage(local_slot).map(|l| crate::pb::DocLineage {
            parent_id: l.parent_id,
            group_id: l.group_id,
            span_start: l.span_start,
            span_end: l.span_end,
        });
        let sentence_spans = store
            .doc_sentences(local_slot)
            .unwrap_or_default()
            .into_iter()
            .map(|(start, end)| crate::pb::OffsetSpan { start, end })
            .collect();
        Some(crate::pb::RerankCandidatePayload {
            text,
            lineage,
            sentence_spans,
        })
    }
}

/// RAII release for the ingest gate.
pub(in crate::node) struct IngestGuard(pub(in crate::node) Arc<std::sync::atomic::AtomicBool>);

impl Drop for IngestGuard {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::Release);
    }
}

/// Acquire a blocking `ShardState` lock via `tokio::task::block_in_place` when
/// called on a multi-threaded Tokio worker so contended acquisitions yield the
/// worker's task queue rather than starving async analysis streams.
fn wait_off_runtime<T>(wait: impl FnOnce() -> T) -> T {
    use tokio::runtime::{Handle, RuntimeFlavor};
    match Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(wait)
        }
        _ => wait(),
    }
}

/// The shard read lock; see [`wait_off_runtime`].
pub(crate) fn read_shard(state: &RwLock<ShardState>) -> std::sync::RwLockReadGuard<'_, ShardState> {
    match state.try_read() {
        Ok(guard) => guard,
        Err(std::sync::TryLockError::Poisoned(poisoned)) => {
            panic!("shard state lock poisoned: {poisoned}")
        }
        Err(std::sync::TryLockError::WouldBlock) => {
            wait_off_runtime(|| state.read().expect("shard state lock poisoned"))
        }
    }
}

/// The shard write lock; see [`wait_off_runtime`].
pub(crate) fn write_shard(
    state: &RwLock<ShardState>,
) -> std::sync::RwLockWriteGuard<'_, ShardState> {
    match state.try_write() {
        Ok(guard) => guard,
        Err(std::sync::TryLockError::Poisoned(poisoned)) => {
            panic!("shard state lock poisoned: {poisoned}")
        }
        Err(std::sync::TryLockError::WouldBlock) => {
            wait_off_runtime(|| state.write().expect("shard state lock poisoned"))
        }
    }
}
