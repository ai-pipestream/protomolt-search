//! Publish a compaction without a log and serve its rows.

use std::time::Duration;

use super::super::publish::{changed_meanwhile, Serving, Steps};
use super::super::recovery::{CommitMarker, PendingCommit};
use super::super::rollback::roll_back_own_cutover;
use super::super::staged_commit::{KeptInputs, StagedCommit};
use super::super::MARKER_FORMAT;
use super::*;
use crate::segments::CatalogCutover;

impl NodeServiceImpl {
    /// Publish the prepared cutover behind the commit marker, with the shard
    /// open for searches, and swap the serving state; sets `marker_written`
    /// once a marker has reached disk, after which a failure is rolled back. A
    /// refusal before that point has published nothing. Returns the replaced
    /// state, for the caller to drop, and how long the swap had the write lock.
    pub(super) fn install_segments(
        &self,
        pre: &SegmentPreflight,
        prepared: PreparedSegmentCutover,
        commit: StagedCommit,
        serving: &Serving,
        marker_written: &mut bool,
    ) -> Result<(ShardState, Duration), Status> {
        let catalog = prepared.catalog.clone();
        let steps = Steps {
            publish: |cutover: &CatalogCutover<'_>| {
                land_and_publish(pre, prepared, commit, cutover, marker_written)
            },
            is_unchanged: |guard: &mut ShardState, (prepared, _): &(PreparedSegmentCutover, _)| {
                self.check_ingest_fence()?;
                guard.check_not_half_installed()?;
                match self.segment_cutover_fence(guard, prepared) {
                    true => Ok(()),
                    false => Err(changed_meanwhile()),
                }
            },
            swap: |guard: &mut ShardState, (prepared, marker)| {
                let pending = PendingCommit {
                    index_path: pre.index_path.clone(),
                    marker,
                    settlement: Default::default(),
                };
                serve(prepared, pending, guard)
            },
        };
        self.publish_and_swap(&pre.index_path, &catalog, serving, steps)
    }
}

fn land_and_publish(
    pre: &SegmentPreflight,
    mut prepared: PreparedSegmentCutover,
    commit: StagedCommit,
    cutover: &CatalogCutover<'_>,
    marker_written: &mut bool,
) -> Result<(PreparedSegmentCutover, CommitMarker), Status> {
    let marker = commit.land().map_err(|failed| {
        *marker_written = failed.landed;
        failed.status
    })?;
    *marker_written = true;
    if let Err(status) = publish_prepared(&mut prepared, cutover) {
        roll_back_own_cutover(&pre.index_path);
        return Err(status);
    }
    Ok((prepared, marker))
}

/// Put the published rows in place of the ones in `guard`, which it returns.
fn serve(
    mut prepared: PreparedSegmentCutover,
    pending: PendingCommit,
    guard: &mut ShardState,
) -> ShardState {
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
        pending_compaction: Some(pending),
        cutover_under_way: false,
        half_installed: None,
        unsealed: Default::default(),
        renumbered: None,
        waiting: Default::default(),
    };
    state.advance_stats_epoch();
    std::mem::replace(guard, state)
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
