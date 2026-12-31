//! Fan-out result types and completion statistics.

use super::*;

/// Resolved per-leg options for one hybrid query.
#[derive(Debug, Clone, Copy)]
pub struct HybridLegs {
    /// Depth each leg (and each shard's fused list) is fetched to.
    pub leg_k: u32,
    /// Vector-leg weight (RRF weight, or blend weight under
    /// SCORE_BLEND). RESOLVED: exactly 0 disables the leg.
    pub vector_weight: f32,
    /// BM25-leg weight (same dual role, same disable rule).
    pub bm25_weight: f32,
    /// RRF constant.
    pub rrf_k: f64,
    /// Fusion strategy (default GLOBAL_RANK).
    pub fusion_mode: FusionMode,
    /// SCORE_BLEND: per-leg score normalization.
    pub normalization: fusion::Normalization,
    /// SCORE_BLEND: combination of normalized leg scores.
    pub combination: fusion::Combination,
    /// Vector-score floor on the result set (see the proto); 0 = off.
    pub min_vector_score: f32,
}

impl HybridLegs {
    /// Whether `leg_k` cuts a leg by score alone and keeps every row that
    /// ties the last one.
    pub(super) fn cut_is_tie_complete(self) -> bool {
        self.fusion_mode == FusionMode::ScoreBlend
    }
}

/// How the shards' providers answered a request's filter, summed over their
/// terminal summaries; `None` when none reported a regime.
pub(super) fn summed_filter_regimes(
    summaries: &[StreamSearchSummary],
) -> Option<crate::pb::DenseFilterRegimes> {
    let mut total = crate::vector::FilterRegimeCounts::default();
    for summary in summaries {
        total.add(crate::vector::FilterRegimeCounts::from_proto(
            summary.filter_regimes.as_ref(),
        ));
    }
    total.to_proto()
}

pub(super) fn summed_tail_enumerated_rows(summaries: &[StreamSearchSummary]) -> u64 {
    summaries.iter().fold(0u64, |acc, summary| {
        acc.saturating_add(summary.tail_enumerated_rows)
    })
}

/// Sealed segments across the shards that answered, and those skipped.
pub(super) fn summed_segments(summaries: &[StreamSearchSummary]) -> (u32, u32) {
    summaries.iter().fold((0, 0), |(total, skipped), summary| {
        (
            u32::saturating_add(total, summary.segments_total),
            u32::saturating_add(skipped, summary.segments_skipped),
        )
    })
}

pub(super) fn summed_patience_stopped(summaries: &[StreamSearchSummary]) -> u32 {
    summaries.iter().fold(0u32, |acc, summary| {
        acc.saturating_add(summary.patience_stopped)
    })
}

pub(super) fn widest_beam(summaries: &[StreamSearchSummary]) -> u32 {
    let beams = summaries.iter().map(|summary| summary.widest_beam);
    beams.max().unwrap_or(0)
}

pub(super) fn beam_doublings(summaries: &[StreamSearchSummary]) -> u32 {
    let doublings = summaries.iter().map(|summary| summary.beam_doublings);
    doublings.max().unwrap_or(0)
}

pub(super) fn entry_restarts(summaries: &[StreamSearchSummary]) -> u32 {
    let restarts = summaries.iter().map(|summary| summary.entry_restarts);
    restarts.fold(0, u32::saturating_add)
}

/// The shards that paused to widen together and were never told to go on.
pub(super) fn widenings_skipped(summaries: &[StreamSearchSummary]) -> u32 {
    let widenings = summaries.iter().filter_map(|it| it.widening.as_ref());
    widenings.map(|it| it.skipped()).sum()
}

/// The shards that went on with a wider walk at once, on what they knew
/// alone.
pub(super) fn widenings_at_once(summaries: &[StreamSearchSummary]) -> u32 {
    let widenings = summaries.iter().filter_map(|it| it.widening.as_ref());
    widenings.map(|it| it.at_once).fold(0, u32::saturating_add)
}

pub(super) fn count_shards_floor_pruned(summaries: &[StreamSearchSummary]) -> u32 {
    summaries
        .iter()
        .filter(|summary| {
            summary.floor_pruned > 0
                || crate::vector::VectorStreamEndReason::from_proto(summary.end_reason)
                    == crate::vector::VectorStreamEndReason::FloorPruned
        })
        .count() as u32
}

/// Outcome of one coordinator fan-out: the merged global top-k plus the
/// per-shard scan statistics (in completion order), the latter powering the
/// floor-sharing benchmark.
#[derive(Debug)]
pub struct FanoutResult {
    /// Merged global top-k (score desc, shard/id tie-break).
    pub hits: Vec<ScoredHit>,
    /// The rows found past the walks' deterministic end
    /// (`RequestFilters::max_opportunistic_hops`), best first, none of them
    /// in `hits`. Empty unless the request bounded them.
    pub opportunistic: Vec<ScoredHit>,
    /// Per-shard scan stats, one entry per shard, in completion order.
    pub shard_stats: Vec<Option<ShardScanStats>>,
    /// The raw per-shard lists (shard index, `(doc_id, score)`), in
    /// completion order. With `tie_complete` set, a shard's list may
    /// exceed k by its boundary tie group, and under `SEEDED_CAP` by the
    /// seed rows its main walk did not return. The cascade pipeline routes
    /// candidates by these shard assignments.
    pub shard_hits: Vec<(u32, Vec<(u64, f32)>)>,
    /// Per-shard wall time in milliseconds as measured at the
    /// coordinator (shard index, ms), in completion order.
    pub shard_wall_ms: Vec<(u32, f32)>,
    /// Hedge legs launched during this fan-out, in every pass it ran (a
    /// `SEEDED_CAP` seed pass included), and
    /// how many of them returned before their primary.
    pub hedges_fired: u64,
    pub hedge_wins: u64,
    /// Passes this fan-out dropped and ran again because a shard it went
    /// on without, or the copy of a shard whose answer it did not take,
    /// had raised the floor, or did not read the rows a seeded cap was
    /// measured on; and how many of them the floors of such
    /// copies would have dropped on their own.
    pub passes_dropped: u64,
    pub passes_dropped_other_copy: u64,
    pub rerank_candidates: HashMap<u64, crate::pb::RerankCandidatePayload>,
    /// Shards the placement mask skipped. Each still has an empty entry in
    /// `shard_hits` and a `None` in `shard_stats`, but none was consulted.
    pub shards_skipped: Vec<u32>,
    /// Collapse fan-outs only: whether every consulted shard answered
    /// `SearchShardDone.parents_colocated`. False proves nothing, and a
    /// plain fan-out always answers false.
    pub parents_colocated: bool,
    /// The floor a `SEEDED_CAP` seed pass measured and the main pass
    /// pruned under; `None` for any other mode, or when the seed found
    /// fewer than k rows and proved no cap.
    pub seeded_cap: Option<f32>,
    /// Whether a main pass that pruned under a seeded cap was dropped, and
    /// the standing one ran as `LOCAL_ONLY`: some shard could not account for
    /// the rows the cap was measured on, or the lower cap did not hold either.
    pub seeded_cap_dropped: bool,
    /// Whether the first main pass was dropped and the standing one ran under
    /// a lower cap: rows the first was measured on went away.
    pub seeded_cap_lowered: bool,
}

impl FanoutResult {
    /// The scan stats of every consulted shard, paired with its shard index.
    /// A skipped shard never ran, so its missing stats are not a missing
    /// report.
    pub(crate) fn consulted_stats(&self) -> Vec<(usize, Option<&ShardScanStats>)> {
        self.shard_hits
            .iter()
            .zip(&self.shard_stats)
            .filter(|((shard, _), _)| !self.shards_skipped.contains(shard))
            .map(|((shard, _), stats)| (*shard as usize, stats.as_ref()))
            .collect()
    }
}

/// What a document-mode streaming fan-out returns (see
/// [`CoordinatorServiceImpl::fanout_stream_search_collapse`]).
pub struct CollapseStreamResult {
    /// The top-k parents' representatives: each parent's best chunk,
    /// score descending, ties by chunk id; `parent_id` set.
    pub hits: Vec<ScoredHit>,
    /// One group per entry of `hits`, same order: every chunk of that
    /// parent scoring at or above `chunk_floor`.
    pub groups: Vec<ParentGroup>,
    /// One ULP below the k-th best parent score, or -inf when fewer
    /// than k parents exist.
    pub chunk_floor: f32,
    /// Every shard's terminal summary. A shard the request went on without
    /// has a stand-in that says so.
    pub summaries: Vec<StreamSearchSummary>,
    /// Parent-floor raises pushed to the fleet.
    pub floors_sent: u64,
    /// Shards where at least one segment's walk pruned candidates against the
    /// shared score floor.
    pub shards_floor_pruned: u32,
    /// Whether every consulted shard's summary answered
    /// `parents_colocated`. False proves nothing.
    pub parents_colocated: bool,
}

/// Result of [`CoordinatorServiceImpl::fanout_stream_search`].
pub struct StreamFanoutResult {
    /// Merged global top-k, in the same total order as
    /// [`FanoutResult::hits`].
    pub hits: Vec<ScoredHit>,
    /// The rows found past the walks' deterministic end
    /// (`RequestFilters::max_opportunistic_hops`), best first, none of them
    /// in `hits`. Empty unless the request bounded them.
    pub opportunistic: Vec<ScoredHit>,
    /// Per-shard terminal summaries, shard order. A shard the request went
    /// on without has a stand-in that says so.
    pub summaries: Vec<StreamSearchSummary>,
    /// Floor raises this coordinator broadcast.
    pub floors_sent: u64,
    /// Shards where at least one segment's walk pruned candidates against the
    /// shared score floor.
    pub shards_floor_pruned: u32,
    /// The floor a `SEEDED_CAP` seed pass measured and the main pass
    /// pruned under; `None` for any other mode, or when the seed found
    /// fewer than k rows and proved no cap.
    pub seeded_cap: Option<f32>,
    /// As [`FanoutResult::seeded_cap_dropped`].
    pub seeded_cap_dropped: bool,
    /// As [`FanoutResult::seeded_cap_lowered`].
    pub seeded_cap_lowered: bool,
}

/// Heap wrapper whose `Ord` IS the merge's total order ([`cmp_hits`]:
/// better entries compare Less), so a max-heap's peek is the worst
/// survivor — the running k-th best.
#[cfg(feature = "net")]
pub(super) struct StreamHeapEntry(pub(super) MergedHit);

#[cfg(feature = "net")]
impl PartialEq for StreamHeapEntry {
    fn eq(&self, other: &Self) -> bool {
        cmp_hits(&self.0, &other.0) == std::cmp::Ordering::Equal
    }
}

#[cfg(feature = "net")]
impl Eq for StreamHeapEntry {}

#[cfg(feature = "net")]
impl PartialOrd for StreamHeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(feature = "net")]
impl Ord for StreamHeapEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        cmp_hits(&self.0, &other.0)
    }
}
