//! Tail catch-up and the cutover under the write fences.

use std::time::Instant;

use tonic::Status;

use crate::node::{Bm25Shard, NodeServiceImpl, ShardState};
use crate::vector::VectorIndex;
use crate::wal::ClockedTail;

use super::publish::Serving;
use super::shadow::{compacted_wal, LogEnd};
use super::staged_commit::StagedCommit;
use super::{
    Analyze, Preflight, Shadow, CUTOVER_RETRIES, MAX_TAIL_PASSES, REPORT_TAIL_PASSES,
    STALLED_TAIL_PASSES,
};

#[path = "cutover_install.rs"]
mod install;
#[cfg(test)]
pub(super) use install::FAIL_ADOPTION;

impl NodeServiceImpl {
    /// The tail loop and the cutover. Returns `(write-lock hold in ms,
    /// unlocked passes)`.
    pub(super) fn tail_and_cut_over(
        &self,
        pre: &Preflight,
        shadow: &mut Shadow,
        tail_bound: usize,
        analyze: &mut Analyze<'_>,
        flush_shadow: &mut dyn FnMut(&mut Shadow) -> Result<(), Status>,
    ) -> Result<(u64, u64), Status> {
        let (mut tail, mut passes) = self.catch_up_compaction(pre, shadow, tail_bound, analyze)?;
        #[cfg(test)]
        super::segment_staging_hook::run(
            super::segment_staging_hook::Point::CaughtUp,
            self,
            &pre.index_path,
        )
        .map_err(|error| Status::internal(format!("caught-up hook: {error}")))?;

        // Reserve commits before taking the seal lock, matching Flush's
        // order. Writers wait asynchronously while analysis and reads can
        // still run. The state lock is held only for the last checks and the
        // swap, not while the disk works.
        let _mutation = self.mutation_gate.blocking_write();
        let _seal = self.seal_lock.lock().expect("seal lock poisoned");
        let mut attempt = 0usize;
        loop {
            attempt += 1;
            let watermark = self.sync_live_wal(pre)?;
            // Analysis may use asynchronous I/O. A live-state lock here
            // can block the runtime workers needed to complete that I/O.
            self.apply_tail(shadow, &mut tail, watermark, analyze)?;
            passes += 1;
            // The shadow is private and the mutation/seal fences still exclude
            // ordinary commits. Sync it without blocking live readers, then
            // validate the live generation and watermark before installing it.
            // Defer this result so a rotated generation, live-WAL error or
            // watermark retry retains the same precedence as before.
            let commit = flush_shadow(shadow)
                .and_then(|()| self.note_log_before(pre, shadow, watermark))
                .and_then(|log_end| Ok((install::stage_commit(pre, shadow)?, log_end)));
            #[cfg(test)]
            super::segment_staging_hook::run(
                super::segment_staging_hook::Point::CommitStaged,
                self,
                &pre.index_path,
            )
            .map_err(|error| Status::internal(format!("staged commit hook: {error}")))?;
            let mut guard = crate::node::write_shard(&self.state);
            let started = Instant::now();
            let Some((commit, log_end)) = current_commit(&mut guard, pre, watermark, commit)?
            else {
                drop(guard);
                if attempt >= CUTOVER_RETRIES {
                    return Err(Status::resource_exhausted(format!(
                        "writes outpace compaction: the live WAL or the files a rollback \
                         restores changed during all {CUTOVER_RETRIES} cutover preparations"
                    )));
                }
                continue;
            };
            self.check_ingest_fence()?;
            guard.check_not_half_installed()?;
            let serving = Serving::until_the_swap(&mut guard)?;
            drop(guard);
            let checked = started.elapsed();
            let (previous, swapped) = self.install(pre, shadow, commit, &serving, &log_end)?;
            drop(previous);
            return Ok(((checked + swapped).as_millis() as u64, passes));
        }
    }

    fn catch_up_compaction(
        &self,
        pre: &Preflight,
        shadow: &mut Shadow,
        tail_bound: usize,
        analyze: &mut Analyze<'_>,
    ) -> Result<(ClockedTail, u64), Status> {
        let mut tail = ClockedTail::start(&pre.gen_dir, pre.cutoff_clock);
        let mut passes = 0u64;
        let mut smallest = usize::MAX;
        let mut stalled = 0u64;
        loop {
            passes += 1;
            if passes > MAX_TAIL_PASSES {
                return Err(Status::resource_exhausted(format!(
                    "writes outpace compaction: {MAX_TAIL_PASSES} tail passes never left fewer \
                     than {tail_bound} records to apply"
                )));
            }
            let watermark = self.sync_live_wal(pre)?;
            let count = self.apply_tail(shadow, &mut tail, watermark, analyze)?;
            if count < tail_bound {
                break;
            }
            if count < smallest {
                smallest = count;
                stalled = 0;
            } else {
                stalled += 1;
                if stalled >= STALLED_TAIL_PASSES {
                    return Err(Status::resource_exhausted(format!(
                        "writes outpace compaction: {STALLED_TAIL_PASSES} consecutive tail \
                         passes read no fewer than {smallest} records (last {count}, \
                         tail_bound {tail_bound}) after {passes} passes; pause writes or \
                         raise tail_bound"
                    )));
                }
            }
            if passes.is_multiple_of(REPORT_TAIL_PASSES) {
                eprintln!(
                    "compaction of {}: still catching up with the writes after {passes} passes \
                     over the log. The last one applied {count} records, the smallest \
                     {smallest}, and one under {tail_bound} ends this",
                    pre.index_path.display()
                );
            }
        }

        Ok((tail, passes))
    }

    // From-segments compaction for WAL-less catalogs: seal the cutoff tail,
    // transplant live rows via `reshard::compact_segments_partitioned`, carry
    // over segments sealed after the cutoff, and swap behind the commit marker.

    /// Seal the tail when it holds rows (or a frozen part is waiting on
    /// its publication). A tail whose documents have not met their vectors
    /// refuses by name instead of sealing documents alone. Returns the rows
    /// the seal covered, 0 when there was nothing to seal.
    pub(super) fn seal_cutoff_tail(&self) -> Result<u64, Status> {
        let (pending, frozen) = {
            let guard = crate::node::read_shard(&self.state);
            let Some(Bm25Shard::Segmented(shard)) = guard.bm25.as_ref() else {
                return Ok(0);
            };
            let vectors = guard
                .index
                .as_ref()
                .and_then(VectorIndex::as_segmented)
                .map_or(0, |p| p.tail().len());
            (
                (shard.tail().next_doc_id() as usize).max(vectors) as u64,
                shard.frozen().is_some(),
            )
        };
        if pending == 0 && !frozen {
            return Ok(0);
        }
        self.seal_tail_aligned()?;
        Ok(pending)
    }

    /// The tail holds documents whose vectors have not arrived, which only
    /// the writer can finish (see `NodeServiceImpl::seal_tail_aligned`).
    pub(super) fn tail_awaits_vectors(guard: &ShardState) -> bool {
        let Some(Bm25Shard::Segmented(shard)) = guard.bm25.as_ref() else {
            return false;
        };
        let Some(provider) = guard.index.as_ref().and_then(VectorIndex::as_segmented) else {
            return false;
        };
        shard.frozen().is_none() && shard.tail().next_doc_id() as usize > provider.tail().len()
    }

    /// The tail is empty on both legs and no seal is in flight.
    pub(super) fn segment_tail_is_clear(guard: &ShardState) -> bool {
        let Some(Bm25Shard::Segmented(shard)) = guard.bm25.as_ref() else {
            return false;
        };
        if shard.tail().next_doc_id() != 0 || shard.frozen().is_some() {
            return false;
        }
        guard
            .index
            .as_ref()
            .and_then(VectorIndex::as_segmented)
            .is_none_or(|p| p.tail().is_empty() && p.frozen().is_none())
    }
}

/// The staged commit, once the write lock is held and nothing has moved
/// under it: the log ends at `watermark`, through which it is synced
/// already, it has taken in no other log since, and the commit's copies are
/// still what a rollback restores.
/// `None` when the cutover has to prepare again.
fn current_commit(
    guard: &mut ShardState,
    pre: &Preflight,
    watermark: u64,
    commit: Result<(StagedCommit, LogEnd), Status>,
) -> Result<Option<(StagedCommit, LogEnd)>, Status> {
    let wal = compacted_wal(guard, pre)?;
    if wal.high_watermark() != watermark {
        return Ok(None);
    }
    let (commit, log_end) = commit?;
    let is_current = log_end.is_current(wal) && commit.is_current()?;
    Ok(is_current.then_some((commit, log_end)))
}
