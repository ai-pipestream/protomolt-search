//! The ingest fence: which writes a shard refuses, and until when.

use crate::node::*;

/// Why a shard refuses writes, and what it still takes.
#[derive(Clone)]
pub(in crate::node) struct IngestFence {
    reason: String,
    ends_open_row: bool,
}

impl NodeServiceImpl {
    /// Fence ingest on this shard: every later ingest stream, delete,
    /// replacement, snapshot install and compaction is refused naming
    /// `reason`, and so is a first vector backend; queries, flushes and
    /// exports are unaffected. Idempotent.
    pub fn fence_ingest(&self, reason: String) {
        self.raise_fence(reason, false);
    }

    /// [`Self::fence_ingest`] for a shard that hands its rows over: a stream
    /// of what the last row still waits for is let in, so that no client is
    /// left with half a row. The stream shows in the shard's health, and what
    /// it brings moves the log's clock.
    pub fn fence_new_rows(&self, reason: String) {
        self.raise_fence(reason, true);
    }

    fn raise_fence(&self, reason: String, ends_open_row: bool) {
        *self.ingest_fence.lock().expect("ingest fence lock") = Some(IngestFence {
            reason,
            ends_open_row,
        });
    }

    /// Take back the fence raised with `reason`. One that was raised since
    /// for another reason stays.
    pub fn lift_ingest_fence(&self, reason: &str) {
        let mut fence = self.ingest_fence.lock().expect("ingest fence lock");
        if fence.as_ref().is_some_and(|fence| fence.reason == reason) {
            *fence = None;
        }
    }

    /// The fence reason, when the shard is fenced.
    pub fn ingest_fence(&self) -> Option<String> {
        self.raised_fence().map(|fence| fence.reason)
    }

    fn raised_fence(&self) -> Option<IngestFence> {
        self.ingest_fence.lock().expect("ingest fence lock").clone()
    }

    /// Refuse a write to a fenced shard.
    ///
    /// A write first takes what the one who raises the fence looks at
    /// afterwards, and asks for the fence then: a stream the shard's one place
    /// for streams, any other write the shard's lock. So a write that finds no
    /// fence is seen by whoever raises it next.
    pub(crate) fn check_ingest_fence(&self) -> Result<(), Status> {
        self.check_fence_for(None)
    }

    fn check_fence_for(&self, brings: Option<RowPart>) -> Result<(), Status> {
        let Some(fence) = self.raised_fence() else {
            return Ok(());
        };
        if fence.ends_open_row && brings.is_some() && brings == self.awaited_part() {
            return Ok(());
        }
        Err(Status::failed_precondition(format!(
            "ingest is fenced on this shard: {}",
            fence.reason
        )))
    }

    /// Claim the single-writer ingest gate, or refuse the stream.
    pub(in crate::node) fn claim_ingest(&self) -> Result<IngestGuard, Status> {
        self.claim_ingest_for(None)
    }

    /// [`Self::claim_ingest`] for a stream that brings one part of each row.
    pub(in crate::node) fn claim_ingest_of(&self, part: RowPart) -> Result<IngestGuard, Status> {
        self.claim_ingest_for(Some(part))
    }

    fn claim_ingest_for(&self, brings: Option<RowPart>) -> Result<IngestGuard, Status> {
        use std::sync::atomic::Ordering;
        // For the caller that need not claim anything: while it holds the
        // claim, a split waits for it.
        self.check_fence_for(brings)?;
        validate_column_tables(&self.config).map_err(Status::failed_precondition)?;
        #[cfg(test)]
        if let Some(path) = self.config.index_path.as_deref() {
            use crate::compaction::segment_staging_hook::{run_in_call, Point};
            run_in_call(Point::IngestAllowed, self, path)?;
        }
        if self
            .ingest_busy
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return Err(Status::failed_precondition(
                "another ingest stream is active on this shard",
            ));
        }
        let claimed = IngestGuard(self.ingest_busy.clone());
        self.check_fence_for(brings)?;
        Ok(claimed)
    }
}
