//! `SEEDED_CAP` on a streamed fan-out whose shards widen together. Each
//! shard's first beam looks as deep as a seed pass would, and pauses. Once
//! every shard has come that far, the cap is just under the `k`-th best of
//! the rows those beams sent, and each shard goes on from where its walks
//! paused to the depth it was asked for, pruning under the cap. No walk runs
//! twice, and no seed pass runs before the streams open.
//!
//! The rows the cap was measured from are rows of the answer, so it holds
//! as the seed's cap does: at least `k` rows score at or above it. When a
//! copy that sent some of them failed and its other copy left the answer
//! short, or a shard failed after its pause and its rows stop at its first
//! beam, the run is dropped and the query runs again without a cap.

use super::takeover::Pass;
use super::*;
use crate::coordinator::vector_fanout::seed_depth;
use crate::pb::FloorPruneMode;

impl CoordinatorServiceImpl {
    /// The filters `query` runs under when its shards measure the cap from
    /// their own first beams: a `SEEDED_CAP` stream of rows whose shards may
    /// widen together. `None` when the seed pass measures it instead.
    pub(super) fn capped_together(&self, query: StreamQuery<'_>) -> Option<RequestFilters> {
        let filters = query.filters;
        if filters.floor_prune_mode != FloorPruneMode::SeededCap
            || !filters.prunes()
            || filters.prune_floor.is_some()
            || self.stream_seed_pass
            || seed_pass_asked()
        {
            return None;
        }
        let shares = self.shard_floor_share_ppms(filters, None);
        let percent = filters.seed_depth_percent.unwrap_or(100);
        let capped = RequestFilters {
            first_depth: Some(seed_depth(query.k, &shares, percent)),
            ..filters.clone()
        };
        let asking = StreamQuery {
            filters: &capped,
            ..query
        };
        let widens = asking.widens_together(self.node_addrs.len());
        (widens && !self.health.takes_seed_pass()).then_some(capped)
    }

    /// Run `query` under `filters` from [`Self::capped_together`]. When its
    /// rows do not prove the cap the shards were told, it runs once more
    /// without one, as `LOCAL_ONLY` does. When a shard, or a relay or shard
    /// behind it, predates a first depth, the query runs with a seed pass,
    /// and so do the searches after it for a while
    /// (`SEED_PASS_AFTER_REFUSAL` in the health ledger).
    pub(super) async fn run_capped(
        &self,
        query: StreamQuery<'_>,
        filters: &RequestFilters,
    ) -> Result<StreamRunResult, Status> {
        let capped = StreamQuery { filters, ..query };
        let mask = self.stream_mask(capped);
        let run = self.start_stream_run(capped, mask.as_ref(), &KnownCopies::of(self))?;
        let mut cap = None;
        let proven = |run: &mut StreamRun<'_>| {
            cap = run.together.told_bar();
            let lost = run.short_by_dropped_rows().is_some() || run.lost_a_widening();
            Ok(!lost && run.proves(cap))
        };
        let known = match self.pass(run, proven).await {
            Ok(Pass::Answered(mut result)) => {
                result.seeded_cap = cap;
                return Ok(*result);
            }
            Ok(Pass::Dropped(known)) => known,
            Err(refused) if refuses_first_depth(&refused) => {
                self.health.refused_first_depth();
                return self.run_seed_pass(query).await;
            }
            Err(status) => return Err(status),
        };
        self.seeded_passes_dropped();
        let mut result = self.run_unseeded(query, &known).await?;
        result.seeded_cap_dropped = true;
        Ok(result)
    }
}

impl CoordinatorServiceImpl {
    /// Run `query` with its seed pass first.
    async fn run_seed_pass(&self, query: StreamQuery<'_>) -> Result<StreamRunResult, Status> {
        match self.stream_seed(query).await? {
            Some(seed) => self.run_seeded(query, seed).await,
            None => self.run_unseeded(query, &KnownCopies::of(self)).await,
        }
    }
}

/// Whether `error` is a shard's refusal of a pruning walk that widens
/// together: what a version that predates a first depth answers for one,
/// itself or through the relay in front of it.
pub(super) fn refuses_first_depth(error: &Status) -> bool {
    error.code() == tonic::Code::InvalidArgument
        && error
            .message()
            .contains("widen_together is not served with floor pruning")
}

/// Whether a measurement asked for the seed pass instead, to compare the two
/// query by query: `PROTOMOLT_TRIAL_SEED_PASS` in a build with the
/// `trial-knobs` feature.
fn seed_pass_asked() -> bool {
    static ASKED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ASKED.get_or_init(|| {
        cfg!(any(test, feature = "trial-knobs"))
            && std::env::var_os("PROTOMOLT_TRIAL_SEED_PASS").is_some()
    })
}
