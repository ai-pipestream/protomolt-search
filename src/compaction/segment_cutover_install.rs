//! Keep WAL-less publication, serving adoption, and rollback under one fence.

use super::super::recovery::{CommitMarker, PendingCommit};
use super::super::rollback::roll_back_own_cutover;
use super::super::staged_commit::{KeptInputs, StagedCommit};
use super::super::MARKER_FORMAT;
use super::*;
use crate::segments::CatalogCutover;

impl NodeServiceImpl {
    /// Publish the prepared cutover and swap the serving state behind the
    /// commit marker; sets `marker_written` once a marker has reached disk,
    /// after which a failure is rolled back. A refusal before that point has
    /// published nothing. Returns the replaced state, for the caller to drop
    /// once it has let go of the write lock.
    pub(super) fn install_segments(
        &self,
        pre: &SegmentPreflight,
        prepared: PreparedSegmentCutover,
        commit: StagedCommit,
        guard: &mut ShardState,
        marker_written: &mut bool,
    ) -> Result<ShardState, Status> {
        let Some(Bm25Shard::Segmented(serving)) = guard.bm25.as_ref() else {
            return Err(Status::aborted(
                "serving shard changed layout before compaction cutover",
            ));
        };
        let serving_snapshot = serving.snapshot().clone();
        let serving_catalog = serving.catalog().clone();
        let shadow_catalog = prepared.catalog.clone();
        shadow_catalog
            .with_caught_up_shadow(&serving_catalog, &serving_snapshot, |cutover| {
                install_fenced(pre, prepared, commit, guard, cutover, marker_written)
            })
            .map_err(Status::aborted)?
    }
}

fn install_fenced(
    pre: &SegmentPreflight,
    mut prepared: PreparedSegmentCutover,
    commit: StagedCommit,
    guard: &mut ShardState,
    cutover: &CatalogCutover<'_>,
    marker_written: &mut bool,
) -> Result<ShardState, Status> {
    let marker = commit.land().map_err(|failed| {
        *marker_written = failed.landed;
        failed.status
    })?;
    *marker_written = true;
    if let Err(status) = publish_prepared(&mut prepared, cutover) {
        roll_back_own_cutover(&pre.index_path);
        return Err(status);
    }
    let shard = prepared.shard.take().expect("prepared once");
    let mapped_binding = shard.binding().cloned();
    let mut state = ShardState {
        multi_res_vectors: std::mem::take(&mut prepared.multi_res_vectors),
        index: prepared.index.take(),
        empty_image: Default::default(),
        exact_vectors: prepared.exact_vectors.take(),
        bm25: Some(Bm25Shard::Segmented(shard)),
        live_docs: prepared.overlay.clone(),
        wal: None,
        parents: Default::default(),
        mapped_binding,
        vector_field: guard.vector_field.clone(),
        vector_embedding: guard.vector_embedding.clone(),
        stats_epoch: guard.stats_epoch,
        rows_history: Default::default(),
        files_current: false,
        stats_incarnation: Default::default(),
        pending_compaction: Some(PendingCommit {
            index_path: pre.index_path.clone(),
            marker,
            settlement: Default::default(),
        }),
        half_installed: None,
        unsealed: Default::default(),
        renumbered: None,
        waiting: Default::default(),
    };
    state.advance_stats_epoch();
    Ok(std::mem::replace(guard, state))
}

/// Copy what a rollback restores and stage the marker that names it, before
/// the cutover takes the write lock.
pub(super) fn stage_commit(
    pre: &SegmentPreflight,
    prepared: &PreparedSegmentCutover,
) -> Result<StagedCommit, Status> {
    let kept = KeptInputs::copy(&pre.index_path)?;
    let marker = CommitMarker {
        format: MARKER_FORMAT,
        old_wal_generation: 0,
        new_wal_generation: 0,
        walless: true,
        work_dir: pre.work_dir.clone(),
        staged_segments: prepared.staged_ids.clone(),
        replaced_segments: prepared.replaced_ids.clone(),
        live_docs_kept: kept.live_docs(),
        manifest_kept: kept.manifest().is_some(),
    };
    StagedCommit::new(kept, marker)
}

fn publish_prepared(
    prepared: &mut PreparedSegmentCutover,
    cutover: &CatalogCutover<'_>,
) -> Result<(), Status> {
    let epoch = prepared
        .epoch
        .checked_add(1)
        .ok_or_else(|| Status::out_of_range("compaction publication epoch exhausted"))?;
    let published = cutover
        .commit_current(epoch)
        .map_err(|e| Status::internal(format!("publish the compacted set: {e}")))?;
    prepared
        .shard
        .as_mut()
        .expect("prepared once")
        .republish_cutover(published.clone(), cutover)
        .map_err(|e| Status::internal(format!("adopt compacted documents: {e}")))?;
    if let Some(provider) = prepared
        .index
        .as_mut()
        .and_then(VectorIndex::as_segmented_mut)
    {
        provider
            .republish(published)
            .map_err(|e| Status::internal(format!("adopt compacted vectors: {e}")))?;
    }
    Ok(())
}
