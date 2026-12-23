//! Per-request candidate-depth quota admission and diagnostics-ring reporting.

use super::*;

/// Candidate-depth quota checks (`check_depths`) and diagnostics-ring depth
/// reporting (`reported_k`) for a public request.
pub(super) trait RequestDepths {
    /// Primary `k` recorded in the diagnostics recent-query ring.
    fn reported_k(&self) -> u32 {
        0
    }

    /// Check request bounds and every candidate-depth parameter against
    /// `principal`'s `max_k` quota (`default_k` is the target coordinator's
    /// `max_k`).
    fn check_depths(&self, _principal: &Principal, _default_k: u32) -> Result<(), Status> {
        Ok(())
    }
}

/// Check a primary `k` field where `0` selects the coordinator's `default_k`.
fn admit_primary_k(principal: &Principal, k: u32, default_k: u32) -> Result<(), Status> {
    if k == 0 {
        principal.admit_default_k(default_k)
    } else {
        principal.admit_k(k)
    }
}

/// Check an auxiliary depth field where `0` leaves the primary depth unchanged.
fn admit_optional_depth(principal: &Principal, depth: u32) -> Result<(), Status> {
    if depth > 0 {
        principal.admit_k(depth)?;
    }
    Ok(())
}

/// Check the auxiliary candidate depths (`legs.leg_k`, implicit RRF leg depth,
/// and `boost.window`) of a [`HybridSearchRequest`].
fn check_hybrid_auxiliary_depths(
    req: &HybridSearchRequest,
    principal: &Principal,
    default_k: u32,
) -> Result<(), Status> {
    if let Some(legs) = &req.legs {
        if legs.leg_k > 0 {
            principal.admit_k(legs.leg_k)?;
        } else if !matches!(
            legs.fusion_mode(),
            crate::pb::FusionMode::Cascade | crate::pb::FusionMode::Unspecified
        ) || (legs.rrf_k.is_finite() && legs.rrf_k > 0.0)
        {
            let rrf = if legs.rrf_k == 0.0 {
                crate::fusion::DEFAULT_RRF_K
            } else if legs.rrf_k.is_finite() && legs.rrf_k > 0.0 {
                f64::from(legs.rrf_k)
            } else {
                0.0
            };
            if rrf > 0.0 {
                let effective = rrf.ceil().min(f64::from(default_k)) as u32;
                principal.admit_k(effective)?;
            }
        }
    }
    if let Some(boost) = &req.boost {
        admit_optional_depth(principal, boost.window)?;
    }
    Ok(())
}

impl RequestDepths for SearchRequest {
    fn reported_k(&self) -> u32 {
        self.k
    }

    fn check_depths(&self, principal: &Principal, default_k: u32) -> Result<(), Status> {
        admit_primary_k(principal, self.k, default_k)
    }
}

impl RequestDepths for Bm25SearchRequest {
    fn reported_k(&self) -> u32 {
        self.k
    }

    fn check_depths(&self, principal: &Principal, default_k: u32) -> Result<(), Status> {
        admit_primary_k(principal, self.k, default_k)
    }
}

impl RequestDepths for PhraseSearchRequest {
    fn reported_k(&self) -> u32 {
        self.base.as_ref().map_or(0, |base| base.k)
    }

    fn check_depths(&self, principal: &Principal, default_k: u32) -> Result<(), Status> {
        if let Some(base) = &self.base {
            base.check_depths(principal, default_k)?;
        }
        Ok(())
    }
}

impl RequestDepths for HybridSearchRequest {
    fn reported_k(&self) -> u32 {
        self.k
    }

    fn check_depths(&self, principal: &Principal, default_k: u32) -> Result<(), Status> {
        admit_primary_k(principal, self.k, default_k)?;
        check_hybrid_auxiliary_depths(self, principal, default_k)
    }
}

impl RequestDepths for VariantSearchRequest {
    fn reported_k(&self) -> u32 {
        self.k
    }

    fn check_depths(&self, principal: &Principal, default_k: u32) -> Result<(), Status> {
        crate::coordinator::check_max_variant_arms(self.variants.len())?;
        admit_primary_k(principal, self.k, default_k)?;
        for variant in &self.variants {
            if let Some(crate::pb::search_variant::Query::Hybrid(hybrid)) = &variant.query {
                check_hybrid_auxiliary_depths(hybrid, principal, default_k)?;
            }
        }
        Ok(())
    }
}

impl RequestDepths for QueryRequest {
    fn reported_k(&self) -> u32 {
        self.k
    }

    fn check_depths(&self, principal: &Principal, default_k: u32) -> Result<(), Status> {
        admit_primary_k(principal, self.k, default_k)?;
        admit_optional_depth(principal, self.selection_k)?;
        for boost in &self.boosts {
            admit_optional_depth(principal, boost.window)?;
        }
        let has_scorer = self
            .scorer
            .as_ref()
            .is_some_and(|s| s.operation != 0 || !s.dimensions.is_empty());
        let pooled_boolean = (has_scorer || !self.boosts.is_empty())
            && matches!(
                self.selection.as_ref().and_then(|s| s.node.as_ref()),
                Some(crate::pb::selection_query::Node::Boolean(_))
            );
        if self.selection_k == 0 && pooled_boolean {
            principal.admit_default_k(default_k)?;
        }
        Ok(())
    }
}

impl RequestDepths for QueryStreamRequest {
    fn reported_k(&self) -> u32 {
        self.query.as_ref().map_or(0, |query| query.k)
    }

    fn check_depths(&self, principal: &Principal, default_k: u32) -> Result<(), Status> {
        if let Some(query) = &self.query {
            query.check_depths(principal, default_k)?;
        }
        Ok(())
    }
}

/// The figures a public response contributes to its ring entry, read
/// without cloning the response.
pub(super) trait RecentFields {
    fn figures(&self) -> crate::diagnostics::RecentFigures {
        Default::default()
    }
}

impl RecentFields for SearchResponse {
    fn figures(&self) -> crate::diagnostics::RecentFigures {
        crate::diagnostics::RecentFigures {
            hits: self.hits.len() as u32,
            segments_total: self.segments_total,
            segments_skipped: self.segments_skipped,
            ..Default::default()
        }
    }
}

impl RecentFields for Bm25SearchResponse {
    fn figures(&self) -> crate::diagnostics::RecentFigures {
        crate::diagnostics::RecentFigures {
            hits: self.hits.len() as u32,
            segments_total: self.segments_total,
            segments_skipped: self.segments_skipped,
            ..Default::default()
        }
    }
}

impl RecentFields for HybridSearchResponse {
    fn figures(&self) -> crate::diagnostics::RecentFigures {
        crate::diagnostics::RecentFigures {
            hits: (self.hits.len() + self.cascade_hits.len()) as u32,
            candidates_collected: self
                .debug
                .as_ref()
                .map(|d| {
                    d.shards
                        .iter()
                        .filter_map(|s| s.scan.as_ref())
                        .map(|s| s.candidates_collected)
                        .sum()
                })
                .unwrap_or(0),
            ..Default::default()
        }
    }
}

impl RecentFields for QueryResponse {
    fn figures(&self) -> crate::diagnostics::RecentFigures {
        let (segments_total, segments_skipped) = self
            .profile
            .as_ref()
            .map_or((0, 0), |p| (p.segments_total, p.segments_skipped));
        crate::diagnostics::RecentFigures {
            hits: (self.hits.len() + self.groups.iter().map(|g| g.hits.len()).sum::<usize>())
                as u32,
            segments_total,
            segments_skipped,
            executed: self.executed.clone(),
            ..Default::default()
        }
    }
}

impl RecentFields for VariantSearchResponse {
    fn figures(&self) -> crate::diagnostics::RecentFigures {
        crate::diagnostics::RecentFigures {
            hits: self.results.iter().map(|r| r.hits.len()).sum::<usize>() as u32,
            ..Default::default()
        }
    }
}

impl RecentFields for AggregateResponse {
    fn figures(&self) -> crate::diagnostics::RecentFigures {
        crate::diagnostics::RecentFigures {
            hits: u32::try_from(self.matched).unwrap_or(u32::MAX),
            ..Default::default()
        }
    }
}

impl RecentFields for PlanPlacementResponse {
    fn figures(&self) -> crate::diagnostics::RecentFigures {
        crate::diagnostics::RecentFigures {
            hits: u32::try_from(self.rows).unwrap_or(u32::MAX),
            ..Default::default()
        }
    }
}

impl RecentFields for SuggestResponse {
    fn figures(&self) -> crate::diagnostics::RecentFigures {
        crate::diagnostics::RecentFigures {
            hits: self.suggestions.len() as u32,
            ..Default::default()
        }
    }
}

impl RecentFields for TermSuggestResponse {
    fn figures(&self) -> crate::diagnostics::RecentFigures {
        crate::diagnostics::RecentFigures {
            hits: self.terms.len() as u32,
            ..Default::default()
        }
    }
}

impl RecentFields for PlanIndexResponse {}
impl RecentFields for DescribeSchemaResponse {}
impl RecentFields for BroadcastVectorBackendResponse {}
impl RecentFields for FreezeTopologyWritesResponse {}
impl RecentFields for PublishTopologyResponse {}
impl RecentFields for AbortTopologyCutoverResponse {}
impl RecentFields for OptimizeDensePolicyResponse {}
impl RecentFields for PreviewDocumentsResponse {}

impl RequestDepths for AggregateRequest {}
impl RequestDepths for PlanPlacementRequest {}
impl RequestDepths for PlanIndexRequest {}
impl RequestDepths for DescribeSchemaRequest {}
impl RequestDepths for BroadcastVectorBackendRequest {}
impl RequestDepths for FreezeTopologyWritesRequest {}
impl RequestDepths for PublishTopologyRequest {}
impl RequestDepths for AbortTopologyCutoverRequest {}
impl RequestDepths for OptimizeDensePolicyRequest {}
impl RequestDepths for ClusterHealthRequest {}
impl RequestDepths for ListCollectionsRequest {}
impl RequestDepths for HealthSummaryRequest {}
impl RequestDepths for PreviewDocumentsRequest {}
// `limit` is not a `k`: it is capped absolutely at MAX_SUGGEST_LIMIT,
// so only the concurrency quota applies.
impl RequestDepths for SuggestRequest {}
// `limit` is per term and capped absolutely too.
impl RequestDepths for TermSuggestRequest {}
impl RequestDepths for Streaming<RoutedIngestMappedRequest> {}
