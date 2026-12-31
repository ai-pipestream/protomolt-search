//! Commit a caught-up shadow while holding the serving and catalog fences.

use super::super::recovery::{CommitMarker, PendingCommit};
use super::super::rollback::roll_back_own_cutover;
use super::super::staged_commit::{KeptInputs, StagedCommit};
use super::super::MARKER_FORMAT;
use super::*;
use crate::node::Renumbered;
use crate::segments::CatalogCutover;
use crate::vector::VectorIndex;
use crate::wal;

impl NodeServiceImpl {
    pub(super) fn install(
        &self,
        pre: &Preflight,
        shadow: &mut Shadow,
        commit: StagedCommit,
        live: &mut ShardState,
    ) -> Result<ShardState, Status> {
        let Some(Bm25Shard::Segmented(serving)) = live.bm25.as_ref() else {
            return Err(Status::aborted(
                "serving shard changed layout before compaction cutover",
            ));
        };
        let Some(Bm25Shard::Segmented(prepared)) = shadow.state.bm25.as_ref() else {
            return Err(Status::internal("the segmented shadow lost its catalog"));
        };
        let serving_snapshot = serving.snapshot().clone();
        let serving = serving.catalog().clone();
        let prepared = prepared.catalog().clone();
        prepared
            .with_caught_up_shadow(&serving, &serving_snapshot, |cutover| {
                self.install_and_activate(pre, shadow, commit, live, cutover)
            })
            .map_err(Status::aborted)?
    }

    fn install_and_activate(
        &self,
        pre: &Preflight,
        shadow: &mut Shadow,
        commit: StagedCommit,
        live: &mut ShardState,
        cutover: &CatalogCutover<'_>,
    ) -> Result<ShardState, Status> {
        // The caller removes the staged outputs after any failure, and keeps
        // the work directory once a marker landed.
        shadow.marker_landed = true;
        let marker = commit.land().map_err(|failed| {
            shadow.marker_landed = failed.landed;
            failed.status
        })?;
        let result = move_shadow_generation(pre, shadow)
            .and_then(|()| publish_segment_shadow(shadow, live, cutover));
        if let Err(status) = result {
            roll_back_own_cutover(&pre.index_path);
            return Err(status);
        }
        shadow.state.pending_compaction = Some(PendingCommit {
            index_path: pre.index_path.clone(),
            marker,
            settlement: Default::default(),
        });
        carry_acknowledged_retirements(shadow, live);
        if let (Some(wal), Some(replaced)) = (shadow.state.wal.as_mut(), live.wal.as_ref()) {
            // A stream can have its place here and no row yet.
            wal.take_next_call(replaced);
        }
        shadow.state.stats_epoch = live.stats_epoch;
        shadow.state.advance_stats_epoch();
        shadow.state.parents = Default::default();
        shadow.state.renumbered = Renumbered::between(live, &shadow.state);
        if let Some(moved) = &shadow.state.renumbered {
            shadow.state.waiting.go_on_at(&live.waiting, moved.to);
        }
        let previous = std::mem::replace(live, std::mem::take(&mut shadow.state));
        live.count_after_cutover();
        Ok(previous)
    }
}

/// The deletes and replacements a flush reported durable in the
/// generation being replaced stay reported in the rewritten one, at the
/// clocks the tail gave them there. Its closing flush commits the cutover
/// only once they are durable again.
fn carry_acknowledged_retirements(shadow: &mut Shadow, live: &ShardState) {
    let reported = live
        .wal
        .as_ref()
        .map_or(0, wal::WalWriter::acknowledged_clock);
    let carried = shadow
        .tailed_retirements
        .iter()
        .rev()
        .find(|(source, _)| *source <= reported);
    if let (Some(&(_, clock)), Some(wal)) = (carried, shadow.state.wal.as_mut()) {
        wal.note_acknowledged(clock);
    }
}

/// Copy what a rollback restores and stage the marker that names it, before
/// the cutover takes the write lock.
pub(super) fn stage_commit(pre: &Preflight, shadow: &Shadow) -> Result<StagedCommit, Status> {
    let kept = KeptInputs::copy(&pre.index_path)?;
    let marker = CommitMarker {
        format: MARKER_FORMAT,
        old_wal_generation: pre.cutoff_generation,
        new_wal_generation: pre.cutoff_generation + 1,
        walless: false,
        work_dir: pre.work_dir.clone(),
        staged_segments: shadow.staged.iter().map(|s| s.segment_id.clone()).collect(),
        replaced_segments: kept
            .manifest()
            .iter()
            .flat_map(|manifest| &manifest.segments)
            .map(|segment| segment.segment_id.clone())
            .collect(),
        live_docs_kept: kept.live_docs(),
        manifest_kept: kept.manifest().is_some(),
    };
    StagedCommit::new(kept, marker)
}

fn move_shadow_generation(pre: &Preflight, shadow: &mut Shadow) -> Result<(), Status> {
    let wal_dir = wal::wal_dir(&pre.index_path);
    let new_generation = pre.cutoff_generation + 1;
    let target = wal::gen_dir(&wal_dir, new_generation);
    let staged_gen = wal::gen_dir(&pre.work_dir.join("wal"), new_generation);
    std::fs::rename(&staged_gen, &target).map_err(|e| {
        Status::internal(format!(
            "move the rewritten generation {} -> {}: {e}",
            staged_gen.display(),
            target.display()
        ))
    })?;
    crate::postings::fsync_parent(&target)
        .map_err(|e| Status::internal(format!("fsync {}: {e}", wal_dir.display())))?;
    shadow
        .state
        .wal
        .as_mut()
        .expect("the shadow keeps its writer")
        .relocate(target)
        .map_err(|e| Status::internal(format!("relocate the rewritten generation: {e}")))
}

fn publish_segment_shadow(
    shadow: &mut Shadow,
    live: &ShardState,
    cutover: &CatalogCutover<'_>,
) -> Result<(), Status> {
    let epoch_of = |state: &ShardState| match state.bm25.as_ref() {
        Some(Bm25Shard::Segmented(shard)) => shard.snapshot().epoch(),
        _ => 0,
    };
    let epoch = epoch_of(live)
        .max(epoch_of(&shadow.state))
        .checked_add(1)
        .ok_or_else(|| Status::out_of_range("compaction publication epoch exhausted"))?;
    let published = cutover
        .commit_current(epoch)
        .map_err(|e| Status::internal(format!("publish the compacted set: {e}")))?;
    #[cfg(test)]
    if FAIL_ADOPTION.with(|fail| fail.replace(false)) {
        return Err(Status::internal(
            "injected adoption failure after the publication",
        ));
    }
    if let Some(Bm25Shard::Segmented(shard)) = shadow.state.bm25.as_mut() {
        shard
            .republish_cutover(published.clone(), cutover)
            .map_err(|e| Status::internal(format!("adopt compacted documents: {e}")))?;
    }
    if let Some(provider) = shadow
        .state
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

#[cfg(test)]
thread_local! {
    /// Fails the next cutover on this thread once its publication is
    /// durable, as an adoption of the compacted set that fails.
    pub(in crate::compaction) static FAIL_ADOPTION: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(all(test, feature = "net"))]
#[path = "cutover_fence_tests.rs"]
mod tests;
