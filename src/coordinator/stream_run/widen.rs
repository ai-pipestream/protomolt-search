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

    /// Once the paused shards are all that is left, tell them what a row
    /// has to score to matter. One that cannot be told by `deadline` keeps
    /// the answer it gave.
    pub(super) async fn widen(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        deadline: tokio::time::Instant,
    ) -> Result<(), Status> {
        if !self.together.all_paused(self.completion.remaining) {
            return Ok(());
        }
        // Every row that is out counts towards the floor the wider walks
        // start from. This only saves work: the bar below decides which
        // rows can still come, and a walk that starts under a lower floor
        // scores more rows on its way to the same answer.
        self.share_held_floor(coordinator);
        let bar = self
            .together
            .bar(self.query.k, self.collector.settled_kth());
        for shard in self.fanout.widen(&mut self.together, bar, deadline).await {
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
