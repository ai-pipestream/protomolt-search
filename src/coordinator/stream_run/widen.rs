//! Widening the shards of a run together (`stream_transport/together.rs`).

use super::collect::check_certificate;
use super::*;

impl StreamQuery<'_> {
    /// Whether the shards of this query may wait for each other before they
    /// widen. Where they may not, each widens on what it knows alone. A
    /// single shard knows all there is to know, and a walk the shared floor
    /// may cut reports scores that depend on when the floor came. Only a
    /// stream of plain rows widens together: a collapse or a fusion leg widens
    /// on its own. A pruning walk waits only when its first beam measures
    /// the cap (`RequestFilters::first_depth`).
    pub(super) fn widens_together(&self, asked: usize) -> bool {
        let filters = self.filters;
        asked > 1
            && !filters.widen_alone
            && self.collect == Collect::Rows
            && !filters.include_rerank_candidate
            && (!filters.prunes() || filters.first_depth.is_some())
            && filters.share_first_lambda.is_none()
            && filters.max_opportunistic_hops.is_none()
            && !filters.exact_fp32_scan
    }
}

impl StreamRun<'_> {
    /// A shard paused its scan until the others have come as far.
    pub(super) fn paused(
        &mut self,
        shard: usize,
        unsettled: crate::pb::StreamUnsettled,
    ) -> Result<(), Status> {
        let scan = self.together.pause(shard, unsettled)?;
        check_certificate(shard, scan)
    }

    /// Once the paused shards are all that is left, or the bar is due
    /// without the rest (`Together::arm`), tell them what a row has to
    /// score to matter; a shard that pauses after that hears the same bar
    /// at once. One that cannot be told by `deadline` keeps the answer it
    /// gave.
    pub(super) async fn widen(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        deadline: tokio::time::Instant,
    ) -> Result<(), Status> {
        let remaining = self.completion.remaining;
        self.together.arm(remaining, self.started.elapsed());
        if !self.together.tells(remaining) {
            return Ok(());
        }
        let bar = match self.together.sent() {
            Some(bar) => bar,
            None => {
                // Every row that is out counts towards the floor the wider
                // walks start from. This only saves work: the bar below
                // decides which rows can still come, and a walk that starts
                // under a lower floor scores more rows on its way to the
                // same answer.
                self.share_held_floor(coordinator);
                let kth = self.collector.settled_kth();
                self.together.bar(self.query.k, kth)
            }
        };
        for shard in self.fanout.widen(&mut self.together, bar, deadline).await {
            self.stand(coordinator, shard)?;
        }
        Ok(())
    }

    /// The shard timeout passed. A paused shard's first walk is whole, so
    /// its answer stands; under a first depth it is a first beam, and the
    /// shard has timed out as one still scanning has.
    pub(super) fn stand_at_timeout(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
    ) -> Result<(), Status> {
        if self.together.caps() {
            return Ok(());
        }
        for shard in self.together.shards() {
            self.stand(coordinator, shard)?;
        }
        Ok(())
    }

    /// Take the answer a paused shard gave for its whole one; the shard is
    /// heard no more. The request reports the widening it skipped.
    pub(super) fn stand(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        shard: usize,
    ) -> Result<(), Status> {
        let Some(scan) = self.together.stand(shard) else {
            return Ok(());
        };
        self.fanout.leave_out(shard);
        self.certified(coordinator, shard, scan)
    }
}

impl StreamCollector {
    fn settled_kth(&self) -> Option<f32> {
        match self {
            Self::Rows(rows) => rows.settled_kth(),
            Self::Parents(_) => None,
        }
    }
}
