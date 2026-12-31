//! Which transport a dense selection runs over. Streaming is the default on
//! a `--stream-search` coordinator. A single dense leaf runs unary only when
//! its plan needs a technique that exists on the unary route alone, and the
//! receipt names the reason (`DenseExecutionOutcome.unary_reason`), so a
//! search that did not stream says why.

use super::provider::DenseProviderFacts;
use super::resolve::PolicyDecision;
use super::*;
use crate::dense_execution::{ResolvedDensePlan, Route};
use crate::pb::{DenseExecutionShape, DenseTechnique, DenseUnaryReason};

/// Whether vector searches stream (`--stream-search`). The library builder,
/// the server and the embedded engine all start from it.
pub const STREAM_SEARCH_BY_DEFAULT: bool = true;

/// Whether lexical searches stream (`--bm25-stream`), for the same three.
pub const BM25_STREAM_BY_DEFAULT: bool = true;

/// Whether a streaming coordinator streams HNSW walks too (`--stream-hnsw`).
/// On: the shards send rows as their walks find them, and widen their
/// unsettled walks together. The builder, the server and the embedded
/// engine start from it.
pub const STREAM_HNSW_BY_DEFAULT: bool = true;

/// The transport a dense selection runs over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DenseTransport {
    /// `StreamSearch`: shards emit rows above a floor the coordinator shares.
    Streaming,
    /// One unary `SearchShard` answer per shard, and why.
    Unary(DenseUnaryReason),
}

impl DenseTransport {
    pub(crate) fn streams(self) -> bool {
        self == DenseTransport::Streaming
    }

    /// Record the transport, and why it is unary, on a receipt.
    pub(crate) fn stamp(self, outcome: &mut crate::pb::DenseExecutionOutcome) {
        let (shape, reason) = match self {
            DenseTransport::Streaming => (
                DenseExecutionShape::Streaming,
                DenseUnaryReason::Unspecified,
            ),
            DenseTransport::Unary(reason) => (DenseExecutionShape::Unary, reason),
        };
        outcome.shape = shape as i32;
        outcome.unary_reason = reason as i32;
    }
}

/// Whether a plan selects by staged bit-plane top-k, which runs on the unary
/// route only: directly, or as the candidate pool an FP32 rescore reads.
pub(crate) fn plan_is_staged(plan: &ResolvedDensePlan) -> bool {
    plan.route == Route::Staged
        || (plan.route == Route::Fp32Pool && plan.pool_selection == DenseTechnique::BitplaneStaged)
}

/// Whether a plan selects by a graph walk, directly or for the candidate pool
/// an FP32 rescore reads.
fn plan_walks(plan: &ResolvedDensePlan) -> bool {
    plan.route == Route::Walk
        || (plan.route == Route::Fp32Pool && plan.pool_selection == DenseTechnique::HnswWalk)
}

impl CoordinatorServiceImpl {
    /// The transport of a plain vector `Search`, whose raw controls name its
    /// technique: it streams on a streaming coordinator unless it asks for
    /// staged selection or a fixed beam per shard (`shard_beam`), or walks a
    /// graph (`walks`) where walks do not stream.
    pub(crate) fn raw_search_transport(
        &self,
        staged_selection: bool,
        shard_beam: bool,
        walks: bool,
    ) -> DenseTransport {
        if !self.stream_search {
            DenseTransport::Unary(DenseUnaryReason::StreamingDisabled)
        } else if staged_selection {
            DenseTransport::Unary(DenseUnaryReason::StagedSelection)
        } else if shard_beam {
            DenseTransport::Unary(DenseUnaryReason::ShardBeam)
        } else if walks && !self.stream_hnsw {
            DenseTransport::Unary(DenseUnaryReason::HnswWalk)
        } else {
            DenseTransport::Streaming
        }
    }

    /// The transport a route runs over regardless of its plan; `None` for
    /// a single leaf, or a leg that can stream, on a streaming coordinator:
    /// its plan decides.
    pub(super) fn fixed_transport(&self, mode: DenseRouteMode) -> Option<DenseTransport> {
        match mode {
            DenseRouteMode::SingleLeaf | DenseRouteMode::CompositeStreamed
                if self.stream_search =>
            {
                None
            }
            DenseRouteMode::SingleLeaf | DenseRouteMode::CompositeStreamed => {
                Some(DenseTransport::Unary(DenseUnaryReason::StreamingDisabled))
            }
            DenseRouteMode::CompositeUnary => {
                Some(DenseTransport::Unary(DenseUnaryReason::CompositeLeg))
            }
            DenseRouteMode::CompositeDecomposed => Some(DenseTransport::Streaming),
        }
    }

    /// Plan a dense leaf that can stream on a streaming coordinator. It streams,
    /// unless the unary route would have served it with a technique that
    /// route alone has: a staged selection, or a policy point measured
    /// unary when no streaming point qualifies. Those run unary, so turning
    /// streaming on changes no request's plan or results. A walk runs unary
    /// too, unless walks stream or only a streaming point qualified it.
    pub(super) async fn decide_streamable(
        &self,
        request: crate::dense_execution::DenseRequest,
        facts: &DenseProviderFacts,
        key: DenseRequestKey<'_>,
    ) -> Result<(PolicyDecision, DenseTransport), Status> {
        // Both plans see the same filter, so it is measured once.
        let mut selectivity = None;
        let streamed = self
            .decide(request, facts, key, true, &mut selectivity)
            .await;
        let streamed = match streamed {
            Ok(streamed) => streamed,
            Err(refused) => {
                return self
                    .unary_point_after_refusal(refused, request, facts, key, &mut selectivity)
                    .await;
            }
        };
        let unary_walk = plan_walks(&streamed.plan) && !self.stream_hnsw;
        if streamed.drifted || (streamed.qualified.is_some() && !unary_walk) {
            // A drifted policy qualifies nothing on either route; asking
            // the unary route too would count the drift twice.
            return Ok((streamed, DenseTransport::Streaming));
        }
        let unary = self
            .decide(request, facts, key, false, &mut selectivity)
            .await?;
        let transport = if streamed.qualified.is_some() {
            if unary.qualified.is_none() {
                // Only the streaming point was measured, so it serves.
                return Ok((streamed, DenseTransport::Streaming));
            }
            DenseTransport::Unary(DenseUnaryReason::HnswWalk)
        } else if unary.qualified.is_some() {
            DenseTransport::Unary(DenseUnaryReason::UnaryPolicyPoint)
        } else if plan_is_staged(&unary.plan) {
            DenseTransport::Unary(DenseUnaryReason::StagedSelection)
        } else if plan_walks(&unary.plan) && !self.stream_hnsw {
            DenseTransport::Unary(DenseUnaryReason::HnswWalk)
        } else if unary.drifted {
            // The unary point qualified but its technique is gone from the
            // fleet: the receipt carries that drift, which was counted, and
            // the exhaustive plan it fell back to streams.
            return Ok((unary, DenseTransport::Streaming));
        } else {
            // No point qualified on either route. The receipt gives the
            // verdict on the points measured nearest to the request.
            let mut streamed = streamed;
            if unary.measured > streamed.measured {
                streamed.plan.fallback_reason = unary.plan.fallback_reason;
            }
            return Ok((streamed, DenseTransport::Streaming));
        };
        Ok((unary, transport))
    }

    /// What serves a leaf the streaming route has no plan for, as when the
    /// provider can only approximate and no `STREAMING` point qualifies: the
    /// point measured for one answer per shard, or else the streaming route's
    /// refusal.
    async fn unary_point_after_refusal(
        &self,
        refused: Status,
        request: crate::dense_execution::DenseRequest,
        facts: &DenseProviderFacts,
        key: DenseRequestKey<'_>,
        selectivity: &mut Option<u32>,
    ) -> Result<(PolicyDecision, DenseTransport), Status> {
        // A drifted policy qualifies nothing on either route and has been
        // counted; asking again would count it twice.
        let measured = refused.code() == tonic::Code::FailedPrecondition
            && request.mode == crate::pb::DenseExecutionMode::Auto
            && self
                .dense_execution_policy
                .current()
                .is_some_and(|policy| super::resolve::check_policy_drift(&policy, facts).is_ok());
        if !measured {
            return Err(refused);
        }
        match self.decide(request, facts, key, false, selectivity).await {
            Ok(unary) if unary.qualified.is_some() => Ok((
                unary,
                DenseTransport::Unary(DenseUnaryReason::UnaryPolicyPoint),
            )),
            _ => Err(refused),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_single_leaf_waits_for_its_plan_only_on_a_streaming_coordinator() {
        let streaming = CoordinatorServiceImpl::new(Vec::new());
        let unary = streaming.clone().with_stream_search(false);
        let disabled = Some(DenseTransport::Unary(DenseUnaryReason::StreamingDisabled));
        let leg = Some(DenseTransport::Unary(DenseUnaryReason::CompositeLeg));
        assert_eq!(unary.fixed_transport(DenseRouteMode::SingleLeaf), disabled);
        assert_eq!(streaming.fixed_transport(DenseRouteMode::SingleLeaf), None);
        let composite = DenseRouteMode::CompositeStreamed;
        assert_eq!(unary.fixed_transport(composite), disabled);
        assert_eq!(streaming.fixed_transport(composite), None);
        for coordinator in [&unary, &streaming] {
            assert_eq!(
                coordinator.fixed_transport(DenseRouteMode::CompositeUnary),
                leg
            );
            assert_eq!(
                coordinator.fixed_transport(DenseRouteMode::CompositeDecomposed),
                Some(DenseTransport::Streaming)
            );
        }
    }

    #[test]
    fn a_raw_search_streams_unless_it_asks_for_staged_selection_or_streaming_is_off() {
        let streaming = CoordinatorServiceImpl::new(Vec::new()).with_stream_hnsw(true);
        let unary = streaming.clone().with_stream_search(false);
        assert_eq!(
            streaming.raw_search_transport(false, false, false),
            DenseTransport::Streaming
        );
        assert_eq!(
            streaming.raw_search_transport(true, false, false),
            DenseTransport::Unary(DenseUnaryReason::StagedSelection)
        );
        assert_eq!(
            streaming.raw_search_transport(false, false, true),
            DenseTransport::Streaming
        );
        for walks in [false, true] {
            assert_eq!(
                streaming.raw_search_transport(false, true, walks),
                DenseTransport::Unary(DenseUnaryReason::ShardBeam)
            );
        }
        let unary_walks = streaming.with_stream_hnsw(false);
        assert_eq!(
            unary_walks.raw_search_transport(false, false, true),
            DenseTransport::Unary(DenseUnaryReason::HnswWalk)
        );
        assert_eq!(
            unary_walks.raw_search_transport(false, false, false),
            DenseTransport::Streaming
        );
        for staged in [false, true] {
            assert_eq!(
                unary.raw_search_transport(staged, staged, staged),
                DenseTransport::Unary(DenseUnaryReason::StreamingDisabled)
            );
        }
    }

    #[test]
    fn the_receipt_names_the_shape_and_why_it_was_unary() {
        let mut outcome = crate::pb::DenseExecutionOutcome::default();
        DenseTransport::Unary(DenseUnaryReason::StagedSelection).stamp(&mut outcome);
        assert_eq!(outcome.shape(), DenseExecutionShape::Unary);
        assert_eq!(outcome.unary_reason(), DenseUnaryReason::StagedSelection);
        DenseTransport::Streaming.stamp(&mut outcome);
        assert_eq!(outcome.shape(), DenseExecutionShape::Streaming);
        assert_eq!(outcome.unary_reason(), DenseUnaryReason::Unspecified);
    }
}
