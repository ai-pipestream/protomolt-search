//! The vector leg of a `GLOBAL_RANK` or `SCORE_BLEND` hybrid as a stream of
//! its own. The shards scan it under one shared floor, the fleet's
//! `leg_k`-th best score so far, and send only what may still be in the leg.
//! The lexical legs run beside it, one call per shard.
//!
//! The floor of one leg says nothing about the other: a rank or a
//! normalized score is known only once its leg is complete.

use super::super::hybrid_context::HybridRound;
use super::super::stream_run::{Collect, StreamQuery, StreamRunResult};
use super::*;

impl CoordinatorServiceImpl {
    /// Whether `legs` run their vector leg as a stream. Not on a coordinator
    /// that does not stream, not where the shards walk a graph and walks do
    /// not stream, and not where only the one call for both legs has what the
    /// request needs: rerank candidates, staged selection, and the read
    /// receipts of a restricted caller.
    pub(in crate::coordinator) fn hybrid_vector_leg_streams(
        &self,
        legs: HybridLegs,
        filters: &RequestFilters,
    ) -> bool {
        legs.vector_weight != 0.0
            && matches!(
                legs.fusion_mode,
                FusionMode::GlobalRank | FusionMode::ScoreBlend
            )
            && !filters.staged_selection
            && self.stream_search
            && (self.stream_hnsw || filters.enumerate_all || self.known_to_scan())
            && self.composite_leg_can_stream(filters.include_rerank_candidate)
    }

    /// Whether every shard has said that its backend scans, and none walks a
    /// graph.
    fn known_to_scan(&self) -> bool {
        self.health.walks(&self.node_addrs) == Some(false)
    }

    /// Whether this fleet and this caller let a composite's vector leg run
    /// apart from the lexical one.
    pub(crate) fn composite_leg_can_stream(&self, rerank_candidates: bool) -> bool {
        !rerank_candidates && !self.has_clustered_vectors() && !self.scoped_vector_scan()
    }

    /// Run the round's vector leg over the shards of its mask: the fleet's
    /// best `leg_k` rows, and for a blend every row that ties the last one.
    /// The lexical legs are asked of the primaries, and each copy numbers
    /// its rows on its own, so this leg is asked of them alone too. `None`
    /// when a shard was lost on the way: the rows of the others were pruned
    /// under a floor its rows had a part in.
    pub(super) async fn stream_vector_leg(
        &self,
        round: HybridRound<'_>,
        mask: Option<&crate::placement::ShardMask>,
    ) -> Result<Option<StreamRunResult>, Status> {
        let (input, legs) = (round.query().input(), round.query().legs());
        let mut primaries = self.clone();
        primaries.replica_addrs.clear();
        // One leg is no preview of the fused answer.
        primaries.query_progress = None;
        let floor = legs.min_vector_score;
        primaries
            .run_whole_stream(
                StreamQuery {
                    request_id: input.request_id(),
                    vector: input.vector(),
                    k: legs.leg_k,
                    initial_floor: (floor > 0.0).then_some(floor),
                    filters: input.filters(),
                    collect: Collect::Leg {
                        tie_complete: legs.cut_is_tie_complete(),
                    },
                },
                mask,
            )
            .await
    }
}
