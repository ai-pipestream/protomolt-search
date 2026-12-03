//! Keep WAL-less publication, serving adoption, and rollback under one fence.

use super::super::recovery::{
    keep_live_docs, marker_on_disk, write_marker, CommitMarker, PendingCommit,
};
use super::super::rollback::recover_interrupted;
use super::super::{manifest_backup_path, MARKER_FORMAT};
use super::*;
use crate::segments::CatalogCutover;

impl NodeServiceImpl {
    /// Publish the prepared cutover and swap the serving state behind the
    /// commit marker; sets `marker_written` once a marker has reached disk,
    /// after which a failure is rolled back. A refusal before that point has
    /// published nothing.
    pub(super) fn install_segments(
        &self,
        pre: &SegmentPreflight,
        prepared: PreparedSegmentCutover,
        guard: &mut ShardState,
        marker_written: &mut bool,
    ) -> Result<(), Status> {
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
                install_fenced(pre, prepared, guard, cutover, marker_written)
            })
            .map_err(Status::aborted)?
    }
}

fn install_fenced(
    pre: &SegmentPreflight,
    mut prepared: PreparedSegmentCutover,
    guard: &mut ShardState,
    cutover: &CatalogCutover<'_>,
    marker_written: &mut bool,
) -> Result<(), Status> {
    let marker = prepare_marker(pre, &prepared)?;
    if let Err(error) = write_marker(&pre.index_path, &marker) {
        // A rename that landed before its directory sync failed leaves this
        // marker on disk. Roll it back now, while nothing is published past
        // its manifest copy; left for the open, it would make every Flush
        // and seal refuse until then. Another run's marker is not this
        // run's to roll back, and one that cannot be read keeps everything
        // for the open.
        let landed = marker_on_disk(&pre.index_path, &marker);
        *marker_written = landed != Some(false);
        if landed == Some(true) {
            recover_interrupted(&pre.index_path);
        }
        return Err(Status::internal(format!(
            "write the compaction marker: {error}"
        )));
    }
    *marker_written = true;
    if let Err(status) = publish_prepared(&mut prepared, cutover) {
        recover_interrupted(&pre.index_path);
        return Err(status);
    }
    let shard = prepared.shard.take().expect("prepared once");
    let mapped_binding = shard.binding().cloned();
    let mut state = ShardState {
        multi_res_vectors: std::mem::take(&mut prepared.multi_res_vectors),
        index: prepared.index.take(),
        exact_vectors: prepared.exact_vectors.take(),
        bm25: Some(Bm25Shard::Segmented(shard)),
        live_docs: prepared.overlay.clone(),
        wal: None,
        parents: None,
        mapped_binding,
        stats_epoch: guard.stats_epoch,
        files_current: false,
        stats_incarnation: Default::default(),
        pending_compaction: Some(PendingCommit {
            index_path: pre.index_path.clone(),
            marker,
            marker_removed: false,
        }),
    };
    state.advance_stats_epoch();
    let previous = std::mem::replace(guard, state);
    drop(previous);
    Ok(())
}

fn prepare_marker(
    pre: &SegmentPreflight,
    prepared: &PreparedSegmentCutover,
) -> Result<CommitMarker, Status> {
    let live_docs_kept = keep_live_docs(&pre.index_path)
        .map_err(|e| Status::internal(format!("keep the live-docs sidecar: {e}")))?;
    let root = crate::node::segments_root(&pre.index_path);
    let current = SegmentCatalog::read_manifest(&root)
        .map_err(Status::internal)?
        .unwrap_or_default();
    crate::segments::write_manifest_file(&manifest_backup_path(&root), &current)
        .map_err(Status::internal)?;
    Ok(CommitMarker {
        format: MARKER_FORMAT,
        old_wal_generation: 0,
        new_wal_generation: 0,
        walless: true,
        work_dir: pre.work_dir.clone(),
        staged_segments: prepared.staged_ids.clone(),
        replaced_segments: prepared.replaced_ids.clone(),
        live_docs_kept,
    })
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
