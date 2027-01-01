//! Segment tail freezing, segment writing, and durable shard flush.

use crate::node::*;

#[cfg(test)]
use crate::compaction::segment_staging_hook::{self, Point};

#[path = "seal_fence.rs"]
mod seal_fence;
#[path = "seal_flush.rs"]
mod seal_flush;
#[path = "seal_write.rs"]
mod seal_write;

pub(in crate::node) use self::seal_fence::durable_live_docs;
pub(super) use self::seal_flush::keep_state_of_unsealed_vectors;
pub(in crate::node) use self::seal_flush::persist_live_docs;

/// What a seal does with a tail that stops inside a row: its last
/// documents have no vectors yet ([`stops_inside_a_row`]). A segment that
/// holds them alone ends vector ingest on the shard, so only a caller of
/// `Flush` decides that no vectors come, and only on a shard that has none.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::node) enum TailSeal {
    /// Seal a documents-only tail; refuse documents and vectors that
    /// disagree (the `Flush` of a copy that follows a log: its primary has sealed
    /// them so).
    Any,
    /// Seal a documents-only tail only on a shard that has held no vector (the
    /// `Flush` call of a client). On one that has, its client ended before it sent the
    /// vectors, and a seal would end vector ingest.
    Whole,
    /// Refuse it: the caller needs every row sealed (compaction).
    Aligned,
    /// Leave it in place for the next flush (a compaction's closing flush,
    /// the seal of a full tail, a reader of the log, a snapshot export, a
    /// shutdown).
    Deferred,
}

/// One of the two parts a row can come in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RowPart {
    Document,
    Vector,
}

/// What a seal in flight writes out (`NodeServiceImpl::seal_tail_with`):
/// the frozen part's rows and shared artifacts, gathered under the
/// write lock, written with no lock held.
pub(in crate::node) struct SealPlan {
    pub(in crate::node) retained: crate::multi_res::MultiResVectors,
    pub(in crate::node) base: usize,
    pub(in crate::node) rows: usize,
    pub(in crate::node) documents: Arc<Bm25Store>,
    pub(in crate::node) live: LiveDocs,
    pub(in crate::node) image: Option<Arc<VectorIndex>>,
    pub(in crate::node) backend_kind: String,
    pub(in crate::node) catalog: crate::segments::SegmentCatalog,
    pub(in crate::node) stage: PathBuf,
    pub(in crate::node) segment_id: String,
    pub(in crate::node) generation: u64,
    pub(in crate::node) parents_colocated: bool,
    /// The model of the vectors, recorded with the segment that adds them.
    pub(in crate::node) embedding: Option<crate::pb::VectorEmbedding>,
}

impl SealPlan {
    fn heap_bytes(&self) -> u64 {
        self.documents.heap_bytes() + self.image.as_ref().map_or(0, |i| i.unsealed_bytes())
    }
}

/// Freeze the vector tail over the same `rows` as the documents (or pick
/// up the frozen image a failed seal left). `None` when it holds no vector.
fn freeze_vector_image(
    provider: Option<&mut SegmentedProvider>,
    rows: usize,
) -> Result<Option<Arc<VectorIndex>>, Status> {
    match provider {
        Some(provider) => match provider.frozen() {
            Some((_, frozen_rows, image)) => Ok((frozen_rows > 0).then(|| Arc::clone(image))),
            None => {
                let held = provider.tail().len();
                let backend = provider
                    .tail()
                    .backend_config()
                    .map_err(|e| Status::internal(format!("tail backend: {e}")))?;
                let dim = provider
                    .tail()
                    .dim_opt()
                    .ok_or_else(|| Status::internal("segmented tail image has no dimension"))?;
                let fresh = VectorIndex::from_backend_config(dim, &backend)
                    .map_err(|e| Status::internal(format!("fresh tail image: {e}")))?;
                let image = provider
                    .freeze_tail(fresh, rows)
                    .map_err(|e| Status::internal(format!("freeze vectors: {e}")))?;
                Ok((held > 0).then_some(image))
            }
        },
        None => Ok(None),
    }
}

/// Whether a vector that comes now has a row to join or to open. The
/// sealed rows without vectors hold every later one off.
pub(in crate::node) fn takes_vectors(provider: &SegmentedProvider) -> bool {
    provider.snapshot().rows_without_vectors() == 0
}

/// Whether a tail of `docs` documents and `vectors` vectors stops inside a
/// row. Documents alone do where the shard `takes_vectors`: theirs can
/// still come.
pub(super) fn stops_inside_a_row(takes_vectors: bool, docs: usize, vectors: usize) -> bool {
    docs != 0 && docs != vectors && (vectors != 0 || takes_vectors)
}

/// The rows a freeze of a tail with `docs` documents and `vectors` vectors
/// covers. `None` for an empty tail, and for one that stops inside a row
/// when `mode` defers it; any other mode refuses that tail by name.
fn rows_to_freeze(
    mode: TailSeal,
    provider: Option<&SegmentedProvider>,
    docs: usize,
) -> Result<Option<usize>, Status> {
    let vectors = provider.map_or(0, |p| p.tail().len());
    if docs == 0 && vectors == 0 {
        return Ok(None);
    }
    let takes_vectors = provider.is_some_and(takes_vectors);
    let holds_vectors = provider.is_some_and(|p| !p.vector_rows().is_empty());
    let closed_by_the_caller = vectors == 0
        && match mode {
            TailSeal::Any => true,
            TailSeal::Whole => !holds_vectors,
            TailSeal::Aligned | TailSeal::Deferred => false,
        };
    if closed_by_the_caller || !stops_inside_a_row(takes_vectors, docs, vectors) {
        return Ok(Some(docs.max(vectors)));
    }
    if mode == TailSeal::Deferred {
        return Ok(None);
    }
    let without_vectors = match (holds_vectors, docs > vectors) {
        (true, true) => {
            ". If no vectors are to come, give the documents that wait for them up with \
              DeleteDocuments, all of them, and flush again"
        }
        (false, true) => {
            ". On a shard that has held no vector, a Flush call seals the documents without \
              them, and the shard takes none from then on"
        }
        (_, false) => "",
    };
    Err(Status::failed_precondition(format!(
        "the tail has {docs} documents and {vectors} vectors; a segment's \
         artifacts cover the same rows, so send AddVectors for each \
         AddDocuments batch before flushing, or ingest through the mapped \
         path, which keeps them aligned{without_vectors}"
    )))
}

/// What writing a shard's tail out takes, without the services around it,
/// so that a node at its write memory limit can seal any shard's tail.
pub(crate) struct TailSealer {
    pub(in crate::node) state: Arc<SharedShard>,
    pub(in crate::node) config: NodeConfig,
    /// Serializes tail seals on this shard while a frozen part is in flight.
    pub(crate) seal_lock: Arc<std::sync::Mutex<()>>,
    pub(in crate::node) retry: super::seal_retry::Retry,
    /// The log that is to follow a lost one, once every row is sealed.
    pub(in crate::node) next_log: std::sync::Mutex<Option<wal::NextLog>>,
}

impl NodeServiceImpl {
    /// Write the tail of a compaction's shadow into the shadow's own set.
    /// Whether it did; a tail caught between a row's documents and its
    /// vectors stays until the vectors are in.
    pub(crate) fn seal_shadow_tail(&self, shadow: &mut ShardState) -> Result<bool, Status> {
        if sealable_rows(shadow).is_none_or(|rows| rows == 0) {
            return Ok(false);
        }
        let state = Arc::new(SharedShard::new(std::mem::take(shadow)));
        let sealer = TailSealer {
            state: Arc::clone(&state),
            config: self.config.clone(),
            seal_lock: Arc::default(),
            retry: Default::default(),
            next_log: Default::default(),
        };
        let sealed = sealer.seal_tail_with(TailSeal::Deferred);
        drop(sealer);
        *shadow = Arc::into_inner(state)
            .expect("the seal kept no handle on the shadow")
            .into_state();
        if sealed? {
            seal_flush::adopt_sealed_exact_vectors(shadow)?;
            return Ok(true);
        }
        Ok(false)
    }
}

/// The rows a tail holds that a seal could take now, or `None` while its
/// documents and vectors disagree. A segment's artifacts cover the same
/// rows, so such a tail waits for the vectors rather than sealing a
/// document-only segment the vectors could never join.
pub(super) fn sealable_rows(guard: &ShardState) -> Option<usize> {
    if guard.rows_in_the_log().is_some() {
        return None;
    }
    let Some(Bm25Shard::Segmented(shard)) = guard.bm25.as_ref() else {
        return None;
    };
    let docs = shard.tail().next_doc_id() as usize;
    let provider = guard.index.as_ref().and_then(VectorIndex::as_segmented);
    let vectors = provider.map_or(0, |p| p.tail().len());
    let takes_vectors = provider.is_some_and(takes_vectors);
    (!stops_inside_a_row(takes_vectors, docs, vectors)).then_some(docs.max(vectors))
}

impl NodeServiceImpl {
    /// A new, empty vector index in the shard's layout: the tail image of
    /// a segmented provider over the catalog's sealed images when the
    /// documents are segmented, else the index as created. Every path
    /// that creates the shard's first index goes through here, so a
    /// calibrated-then-ingested segmented shard seals its vectors like
    /// an ingested-then-calibrated one.
    pub(crate) fn adopt_layout(
        bm25: Option<&Bm25Shard>,
        created: VectorIndex,
    ) -> Result<VectorIndex, Status> {
        match bm25 {
            Some(Bm25Shard::Segmented(g)) => {
                let provider = SegmentedProvider::open(g.snapshot().clone(), created)
                    .map_err(|e| Status::failed_precondition(format!("{e}")))?;
                Ok(VectorIndex::from_provider(provider))
            }
            _ => Ok(created),
        }
    }

    /// The seal of a `Flush` call, without the rest of the flush.
    #[cfg(test)]
    pub(crate) fn seal_tail(&self) -> Result<bool, Status> {
        self.seal_tail_with(TailSeal::Any)
    }

    /// The seal of a sealer that runs beside live ingest (compaction): with
    /// a vector provider configured it refuses, under the same write lock
    /// that would freeze the tail, a tail whose documents have no vectors
    /// yet. Freezing it would seal the documents alone and the vectors that
    /// follow would be refused.
    pub(crate) fn seal_tail_aligned(&self) -> Result<bool, Status> {
        self.seal_tail_with(TailSeal::Aligned)
    }

    /// Seal a segmented shard's heap tail into a new catalog segment: freeze
    /// the tail under the write lock and log its flush marker, then sync the
    /// log, write/hash/fsync segment artifacts and publish the manifest
    /// unlocked, and republish the new snapshot under the write lock.
    pub(in crate::node) fn seal_tail_with(&self, mode: TailSeal) -> Result<bool, Status> {
        self.sealer.seal_tail_with(mode)
    }
}

impl TailSealer {
    /// The shard, for messages.
    pub(in crate::node) fn name(&self) -> String {
        match &self.config.index_path {
            Some(path) => format!("shard {}", path.display()),
            None => "an in-memory shard".to_string(),
        }
    }

    /// Whether the tail holds documents that only their vectors keep from
    /// being written out.
    pub(in crate::node) fn awaits_vectors(&self) -> bool {
        let guard = read_shard(&self.state);
        self.config.index_path.is_some()
            && matches!(guard.bm25.as_ref(), Some(Bm25Shard::Segmented(_)))
            && sealable_rows(&guard).is_none()
    }

    /// The rows the shard still takes back from its log, and the bytes of the
    /// rows it holds unsealed until then; `None` when all are back.
    pub(in crate::node) fn coming_back(&self) -> Option<(u64, u64)> {
        let guard = read_shard(&self.state);
        let kept = guard.rows_in_the_log()?;
        Some((kept.rows(), guard.unsealed_bytes()))
    }

    /// What a seal would take off the count now; `None` when it would free
    /// no heap.
    pub(in crate::node) fn sealable_bytes(&self) -> Option<u64> {
        self.config.index_path.as_ref()?;
        let guard = read_shard(&self.state);
        let left_frozen =
            matches!(guard.bm25.as_ref(), Some(Bm25Shard::Segmented(s)) if s.frozen().is_some());
        let rows = sealable_rows(&guard);
        (left_frozen || rows.is_some_and(|rows| rows > 0)).then(|| guard.unsealed_bytes())
    }

    /// Whether a seal or a cutover is under way.
    pub(in crate::node) fn is_sealing(&self) -> bool {
        matches!(
            self.seal_lock.try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        )
    }

    /// See `NodeServiceImpl::seal_tail`.
    pub(in crate::node) fn seal_tail_with(&self, mode: TailSeal) -> Result<bool, Status> {
        let _one_at_a_time = self.seal_lock.lock().expect("seal lock poisoned");
        let Some((plan, log)) = self.freeze_tail(mode)? else {
            return Ok(false);
        };
        let synced = seal_fence::finish_log_sync(log)?;
        let outcome = self.write_segment(&plan);
        let _ = std::fs::remove_dir_all(&plan.stage);
        let published = outcome?;
        let mut guard = write_shard(&self.state);
        let Some(Bm25Shard::Segmented(shard)) = guard.bm25.as_mut() else {
            return Err(Status::internal(
                "the segmented shard changed layout while a seal was in flight",
            ));
        };
        shard
            .republish(published.clone())
            .map_err(|e| Status::internal(format!("republish segments: {e}")))?;
        if let Some(provider) = guard.index.as_mut().and_then(VectorIndex::as_segmented_mut) {
            provider
                .republish(published)
                .map_err(|e| Status::internal(format!("republish vectors: {e}")))?;
        }
        if let (Some(wal), Some(synced)) = (guard.wal.as_mut(), synced) {
            wal.note_synced(synced);
            wal.flush_marker_in_force((plan.base + plan.rows) as u64);
        }
        guard.advance_stats_epoch_keeping_rows();
        let freeing = self.config.write_memory.receive(plan.heap_bytes());
        guard.count_unsealed(&self.config.write_memory);
        drop(guard);
        drop(plan);
        drop(freeing);
        // The frozen tail just went out of scope: hand its freed pages
        // back to the kernel. glibc keeps freed small chunks in the
        // arena that allocated them, and a long ingest touches a
        // different arena per stream, so without this a node's resident
        // set grows by a tail's worth per seal (measured 4 GB per
        // million rows; MALLOC_ARENA_MAX=2 in the launch environment
        // bounds the spread, this returns the rest).
        #[cfg(all(feature = "net", target_os = "linux", target_env = "gnu"))]
        // SAFETY: malloc_trim takes an integer pad and touches only the
        // allocator's own free lists; it has no preconditions.
        unsafe {
            libc::malloc_trim(0);
        }
        Ok(true)
    }

    /// Refuse while a compaction commit marker is on disk with no cutover
    /// pending: an install whose marker write failed and left a marker it
    /// cannot read or that is not its own, or something outside the node,
    /// left it. The next open rolls the shard back to
    /// the catalog its cutover found, or refuses if it cannot read the marker;
    /// either way a seal (and so a Flush, which freezes its tail first), a
    /// publication or a snapshot install now would ack or publish what that
    /// open does not serve. Removing the marker and any manifest copy while
    /// the node runs keeps what it serves, which holds every acked row.
    pub(in crate::node) fn check_no_stranded_marker(
        &self,
        guard: &ShardState,
    ) -> Result<(), Status> {
        let Some(index_path) = self.config.index_path.as_ref() else {
            return Ok(());
        };
        if guard.pending_compaction.is_some() {
            return Ok(());
        }
        if guard.cutover_under_way {
            return Err(Status::failed_precondition(
                "a compaction is publishing its rows on this shard; try again once it is done",
            ));
        }
        let marker = crate::compaction::marker_path(index_path);
        let on_disk = marker.try_exists().map_err(|e| {
            Status::internal(format!(
                "check for the compaction marker {}: {e}",
                marker.display()
            ))
        })?;
        if on_disk {
            let copy =
                crate::compaction::manifest_backup_path(&crate::node::segments_root(index_path));
            return Err(Status::failed_precondition(format!(
                "compaction marker {} is on disk with no cutover pending: the next open rolls \
                 this shard back to the catalog its cutover found, or refuses if it cannot read \
                 the marker, so nothing is flushed, sealed, published or read from the WAL \
                 while it is there. Remove the marker by hand, and {} where its cutover kept \
                 one, and sync their directories, to go on serving the shard as it is",
                marker.display(),
                copy.display()
            )));
        }
        Ok(())
    }

    /// Whether the tail holds every row that is not sealed. While some are
    /// still in the log it has a part of them at most, and a seal in any
    /// mode but [`TailSeal::Deferred`] is refused.
    fn tail_can_seal(&self, guard: &ShardState, mode: TailSeal) -> Result<bool, Status> {
        guard.check_catalog_publication()?;
        self.check_no_stranded_marker(guard)?;
        if mode != TailSeal::Deferred {
            guard.check_rows_are_back()?;
        }
        seal_flush::check_vectors_can_seal(guard)?;
        Ok(guard.rows_in_the_log().is_none())
    }

    /// Step one of a seal, under the write lock: freeze the tail (or
    /// pick up the frozen part a failed seal left) and gather what the
    /// writer needs, with the log sync it finishes before it publishes.
    /// `None` when there is nothing to seal, or when `mode` defers a tail
    /// whose documents and vectors disagree (see [`TailSeal`]).
    pub(in crate::node) fn freeze_tail(
        &self,
        mode: TailSeal,
    ) -> Result<Option<(SealPlan, Option<wal::LogSync>)>, Status> {
        let mut guard = write_shard(&self.state);
        if !self.tail_can_seal(&guard, mode)? {
            return Ok(None);
        }
        seal_fence::publish_binding(&mut guard)?;
        let embedding = seal_fence::seal_embedding(&guard)?;
        let ShardState {
            bm25,
            index,
            live_docs,
            multi_res_vectors,
            mapped_binding,
            wal,
            ..
        } = &mut *guard;
        let Some(Bm25Shard::Segmented(shard)) = bm25.as_mut() else {
            return Ok(None);
        };
        let provider = index.as_mut().and_then(VectorIndex::as_segmented_mut);
        let (base, rows, documents) = match shard.frozen() {
            Some((base, rows, store)) => (base as usize, rows as usize, Arc::clone(store)),
            None => {
                let base = shard.tail_base() as usize;
                let docs = shard.tail().next_doc_id() as usize;
                let Some(rows) = rows_to_freeze(mode, provider.as_deref(), docs)? else {
                    return Ok(None);
                };
                let fresh = heap_store(&self.config).map_err(Status::failed_precondition)?;
                shard.tail_mut().set_binding(mapped_binding.clone());
                let staged = seal_fence::stage_flush_marker(wal, (base + rows) as u64)?;
                let frozen = shard.freeze_tail(fresh, rows as u32);
                settle(wal, staged, frozen.is_ok());
                (base, rows, frozen.map_err(Status::internal)?)
            }
        };
        // Both parts of the rows are frozen before the log can refuse: later vectors would
        // join the ones of a tail that has lost its documents.
        let image = freeze_vector_image(provider, rows)?;
        let log = seal_fence::begin_log_sync(wal)?;
        let backend_kind = image
            .as_ref()
            .map(|i| i.descriptor().backend_kind)
            .unwrap_or_default();
        // Assign `epoch + 1` as a monotonic segment ID so post-compaction seals
        // cannot collide with unretired pre-compaction segment directories.
        let generation = shard.snapshot().epoch() + 1;
        let segment_id = shard.catalog().next_segment_id(generation);
        let plan = SealPlan {
            retained: multi_res_vectors
                .range(base as u32, rows as u32)
                .map_err(|error| Status::internal(error.to_string()))?,
            base,
            rows,
            documents,
            live: seal_fence::frozen_live_docs(
                live_docs,
                wal.as_ref(),
                self.config.slot_offset,
                base,
                rows,
            )?,
            image,
            backend_kind,
            catalog: shard.catalog().clone(),
            stage: shard.stage_dir(segment_id.strip_prefix("seg-").unwrap_or(&segment_id)),
            segment_id,
            generation,
            parents_colocated: shard
                .frozen_parents_colocated()
                .expect("the seal froze the tail above"),
            embedding,
        };
        Ok(Some((plan, log)))
    }
}

impl NodeServiceImpl {
    /// See [`TailSealer::check_no_stranded_marker`].
    pub(crate) fn check_no_stranded_marker(&self, guard: &ShardState) -> Result<(), Status> {
        self.sealer.check_no_stranded_marker(guard)
    }

    /// Whether the tail reached `--seal-tail-docs` (documents or
    /// vectors; the mapped path grows them together).
    pub(in crate::node) fn tail_full(&self) -> bool {
        if self.config.seal_tail_docs == 0 || self.config.index_path.is_none() {
            return false;
        }
        let bound = self.config.seal_tail_docs as usize;
        sealable_rows(&read_shard(&self.state)).is_some_and(|rows| rows >= bound)
    }

    /// Seal the tail when it reached the configured size, so a long
    /// ingest stays bounded without a flush; whether it did. Blocking; the
    /// ingest loops call it through [`Self::seal_if_due`].
    ///
    /// The rows are in the log and in the shard, so a seal that fails says nothing of the
    /// write that was the last before it. It is tried again a little later, and past the
    /// node's write memory a write waits for it, or is refused before anything is stored.
    ///
    /// A document that arrives once the tail was found full may have no
    /// vector yet. Such a tail waits for the call that completes it.
    pub(in crate::node) fn seal_if_due_blocking(&self) -> bool {
        if !self.tail_full() || !self.sealer.retry.is_due() {
            return false;
        }
        let sealed = self.seal_full_tail();
        self.sealer.retry.note(sealed.is_ok());
        sealed.unwrap_or_else(|status| {
            eprintln!("cannot write out {} yet: {status}", self.sealer.name());
            false
        })
    }

    fn seal_full_tail(&self) -> Result<bool, Status> {
        #[cfg(test)]
        if let Some(index_path) = self.config.index_path.as_ref() {
            segment_staging_hook::run_in_call(Point::SealDue, self, index_path)?;
        }
        self.seal_tail_with(TailSeal::Deferred)
    }

    /// The async face of the due-check for the ingest loops: the seal
    /// itself runs on a blocking thread, with the shard lock free.
    pub(in crate::node) async fn seal_if_due(&self) -> Result<bool, Status> {
        if !self.tail_full() || !self.sealer.retry.is_due() {
            return Ok(false);
        }
        let service = self.clone();
        tokio::task::spawn_blocking(move || service.seal_if_due_blocking())
            .await
            .map_err(|e| Status::internal(format!("seal task failed: {e}")))
    }
}
