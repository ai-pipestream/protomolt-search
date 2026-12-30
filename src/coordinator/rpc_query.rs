//! Query RPC admission, execution, and response assembly.

use super::*;
use crate::pb::FloorPruneMode;

impl CoordinatorServiceImpl {
    /// Public unified query adapter delegating to route handlers (`src/query.rs`).
    pub(super) async fn rpc_query(
        &self,
        request: Request<crate::pb::QueryRequest>,
    ) -> Result<Response<crate::pb::QueryResponse>, Status> {
        crate::metrics::timed(Route::Query, request, |request| async move {
            self.admit(&request.get_ref().collection)?;
            if let Some(snapshot) = self.request_snapshot() {
                return Box::pin(SearchService::query(
                    &snapshot,
                    crate::metrics::nested(request),
                ))
                .await;
            }
            let grpc_budget = crate::relay::grpc_timeout(request.metadata());
            let access = request
                .extensions()
                .get::<crate::pb::AccessDecision>()
                .cloned();
            let request = request.into_inner();
            self.require_topology_generation(request.required_topology_generation)?;
            let response = self
                .execute_query(request, access.as_ref(), grpc_budget)
                .await?;
            Ok(Response::new(response))
        })
        .await
    }
}

impl CoordinatorServiceImpl {
    pub(super) async fn rpc_search(
        &self,
        request: Request<SearchRequest>,
    ) -> Result<Response<SearchResponse>, Status> {
        crate::metrics::timed(Route::Search, request, |request| async move {
            self.admit(&request.get_ref().collection)?;
            if let Some(snapshot) = self.request_snapshot() {
                return Box::pin(SearchService::search(
                    &snapshot,
                    crate::metrics::nested(request),
                ))
                .await;
            }
            let grpc_budget = crate::relay::grpc_timeout(request.metadata());
            let req = request.into_inner();
            access::require_vector_field(&req.field, &req.embedding_model)?;
            let asks = request_policy::RequestAsks::from(&req);
            self.serve_request(asks, grpc_budget, |scoped| async move {
                let search = |scoped: Self| {
                    let req = req.clone();
                    async move { scoped.search_with_evidence(req, false, None).await }
                };
                let (mut response, _) = scoped.run_confirmed(search).await?;
                response.set_outcome(scoped.disclosed_outcome()?);
                Ok(Response::new(response))
            })
            .await
        })
        .await
    }

    /// The vector search of an admitted request, with what its scan did.
    /// Narrows the search to its vector field and pins its read versions,
    /// each by running the search again on the narrowed clone. A planned
    /// `transport` comes from the dense plan; without one, a plain `Search`
    /// takes the one its raw controls imply.
    pub(crate) async fn search_with_evidence(
        &self,
        mut req: SearchRequest,
        exact_fp32_scan: bool,
        transport: Option<DenseTransport>,
    ) -> Result<(SearchResponse, DenseScanExecution), Status> {
        if !req.field.is_empty() {
            let scoped = self.for_vector_field(&req.field, &req.embedding_model)?;
            req.field.clear();
            return Box::pin(scoped.search_with_evidence(req, exact_fp32_scan, transport)).await;
        }
        if self.scoped_vector_scan() && self.query_read_versions.is_none() {
            let mut filters = RequestFilters::compile(&req.geo_filters, &req.filter)?;
            filters.floor_prune = req.floor_prune;
            filters.floor_greediness_ppm = req.floor_greediness_ppm;
            filters.floor_clamp_min = req.floor_clamp_min;
            filters.exact_fp32_scan = exact_fp32_scan;
            self.check_vector_scan(&filters, req.collapse_parents)?;
            let (pinned, _) = self.pin_read_versions().await?;
            return Box::pin(pinned.search_with_evidence(req, exact_fp32_scan, transport)).await;
        }
        self.search_vectors(req, exact_fp32_scan, transport).await
    }

    /// The validated vector search past admission, scoping, and read pinning.
    async fn search_vectors(
        &self,
        req: SearchRequest,
        exact_fp32_scan: bool,
        planned: Option<DenseTransport>,
    ) -> Result<(SearchResponse, DenseScanExecution), Status> {
        self.vector_field()?;
        let k = self.resolve_k(req.k)?;
        if req.vector.is_empty() {
            return Err(Status::invalid_argument("empty query vector"));
        }
        if req.vector.iter().any(|x| !x.is_finite()) {
            return Err(Status::invalid_argument(
                "query vector has non-finite coordinates",
            ));
        }
        let raw = raw_search_controls(&req);
        self.validate_raw_dense_controls(&raw).await?;
        let request_id = if req.request_id.is_empty() {
            format!(
                "req-{}-{}",
                std::process::id(),
                REQUEST_COUNTER.fetch_add(1, AtomicOrdering::Relaxed)
            )
        } else {
            req.request_id.clone()
        };
        let mut filters = search_filters(&req, k)?;
        check_floor_mode(&filters, exact_fp32_scan)?;
        filters.exact_fp32_scan = exact_fp32_scan;
        self.check_vector_scan(&filters, req.collapse_parents)?;
        let shard_beam = req.shard_beam_multiple.is_some();
        if shard_beam && planned.is_some_and(DenseTransport::streams) {
            return Err(Status::invalid_argument(
                "shard_beam_multiple runs on the unary route only, and this search was planned to stream",
            ));
        }
        let raw_transport = |walks| {
            let walks = walks && !req.enumerate_all && !exact_fp32_scan;
            planned.unwrap_or_else(|| {
                self.raw_search_transport(req.staged_selection, shard_beam, walks)
            })
        };
        let (mut response, exec) = self
            .search_fleet(request_id, &req, k, &filters, raw_transport)
            .await?;
        if req.floor_prune == Some(true) {
            let ran = floor_mode_run(filters.floor_prune_mode, response.seeded_cap_dropped);
            response.set_floor_prune_mode(ran);
        }

        if req.enumerate_all {
            crate::dense_execution::verify_exhaustive_scan(
                crate::dense_execution::Route::EnumerateAll,
                &exec.evidence,
            )
            .map_err(dense_status)?;
        }
        Ok((response, exec))
    }

    /// The search on the backend that holds the vectors: the shards, or the
    /// clustered one unless the request rescores every row. `transport` names
    /// the one to run on for shards that walk a graph, or do not.
    async fn search_fleet(
        &self,
        request_id: String,
        req: &SearchRequest,
        k: u32,
        filters: &RequestFilters,
        transport: impl Fn(bool) -> DenseTransport,
    ) -> Result<(SearchResponse, DenseScanExecution), Status> {
        if !self.has_clustered_vectors() {
            let scan = |on| self.search_shards(request_id.clone(), req, k, filters, on);
            let ((response, mut exec), rows) = self.scan_checked(transport, scan).await?;
            exec.evidence.rows = rows;
            return Ok((response, exec));
        }
        #[cfg(feature = "net")]
        if !filters.exact_fp32_scan {
            return self.search_clustered(request_id, req, k, filters).await;
        }
        self.ensure_shard_vector_rows().await?;
        let corpus = self.clustered_quality_identity().await?;
        let (response, mut exec) = self
            .search_shards(request_id, req, k, filters, transport(false))
            .await?;
        exec.evidence.rows = corpus.map_or(0, |id| id.rows);
        Ok((response, exec))
    }

    #[cfg(feature = "net")]
    async fn search_clustered(
        &self,
        request_id: String,
        req: &SearchRequest,
        k: u32,
        filters: &RequestFilters,
    ) -> Result<(SearchResponse, DenseScanExecution), Status> {
        let (hits, groups, chunk_floor, parents_colocated, shards_skipped) = if req.collapse_parents
        {
            let (collapsed, shards_skipped) = self
                .clustered_parent_collapse(&request_id, &req.vector, k, filters)
                .await?;
            (
                collapsed.hits,
                collapsed.groups,
                collapsed.chunk_floor,
                collapsed.parents_colocated,
                shards_skipped,
            )
        } else {
            let result = self
                .clustered_vector_candidates(&request_id, &req.vector, k, None, false, filters)
                .await?;
            let shards_skipped = result.shards_skipped();
            let hits = result
                .hits
                .into_iter()
                .map(|(vector_id, score)| ScoredHit {
                    identity: None,
                    vector_id,
                    score,
                    parent_id: 0,
                    rerank_candidate: None,
                    ..Default::default()
                })
                .collect();
            (hits, Vec::new(), 0.0, false, shards_skipped)
        };
        let rows = self
            .clustered_quality_identity()
            .await?
            .map_or(0, |id| id.rows);
        Ok((
            SearchResponse {
                request_id,
                hits,
                groups,
                chunk_floor,
                parents_colocated,
                ..Default::default()
            },
            DenseScanExecution {
                shards_skipped,
                ..clustered_scan_execution(rows)
            },
        ))
    }

    /// The search on the shards. The caller knows how many rows they hold and
    /// puts that into the evidence.
    async fn search_shards(
        &self,
        request_id: String,
        req: &SearchRequest,
        k: u32,
        filters: &RequestFilters,
        transport: DenseTransport,
    ) -> Result<(SearchResponse, DenseScanExecution), Status> {
        if transport.streams() {
            return self
                .search_shards_streaming(request_id, req, k, filters)
                .await;
        }
        let result = if req.collapse_parents {
            self.fanout_search_collapse(&request_id, &req.vector, k, filters)
                .await?
        } else {
            self.fanout_search(
                &request_id,
                &req.vector,
                k,
                filters.exact_fp32_scan,
                filters,
            )
            .await?
        };
        let exec = self.evidence_from_fanout(&result, 0);
        Ok((unary_search_response(request_id, result, filters), exec))
    }

    /// Document mode on a streaming coordinator aggregates parents here
    /// from tagged chunk emissions, and the response carries the chunk groups of each parent.
    async fn search_shards_streaming(
        &self,
        request_id: String,
        req: &SearchRequest,
        k: u32,
        filters: &RequestFilters,
    ) -> Result<(SearchResponse, DenseScanExecution), Status> {
        let collapse = req.collapse_parents;
        let run = self
            .run_stream_query(super::stream_run::StreamQuery {
                request_id: &request_id,
                vector: &req.vector,
                k,
                initial_floor: None,
                filters,
                collect: super::stream_run::Collect::parents_if(collapse),
            })
            .await?;
        // The run's own skip set: evidence names the shards it consulted.
        let exec = self.evidence_from_summaries(
            &run.summaries,
            run.skipped.as_deref(),
            0,
            run.shards_floor_pruned,
        );
        let hits = response_hits(filters, run.hits, run.opportunistic);
        let mut response = stream_search_response(request_id, &run.summaries, hits);
        response.shards_floor_pruned = run.shards_floor_pruned;
        response.seeded_cap_dropped = run.seeded_cap_dropped;
        response.seeded_cap_lowered = run.seeded_cap_lowered;
        if collapse {
            response.groups = run.groups;
            response.chunk_floor = run.chunk_floor;
            // Only a collapse stream claims colocation.
            response.parents_colocated = run.parents_colocated;
        }
        Ok((response, exec))
    }
}

fn stream_search_response(
    request_id: String,
    summaries: &[StreamSearchSummary],
    hits: Vec<ScoredHit>,
) -> SearchResponse {
    let (segments_total, segments_skipped) = summed_segments(summaries);
    SearchResponse {
        segments_total,
        segments_skipped,
        filter_regimes: summed_filter_regimes(summaries),
        tail_enumerated_rows: summed_tail_enumerated_rows(summaries),
        patience_stopped: summed_patience_stopped(summaries),
        widest_beam: widest_beam(summaries),
        beam_doublings: beam_doublings(summaries),
        entry_restarts: entry_restarts(summaries),
        widenings_skipped: widenings_skipped(summaries),
        request_id,
        hits,
        ..Default::default()
    }
}

fn raw_search_controls(req: &SearchRequest) -> crate::dense_execution::RawDenseControls {
    crate::dense_execution::RawDenseControls {
        collapse_parents: req.collapse_parents,
        filter_strategy: req.filter_strategy,
        enumerate_all: req.enumerate_all,
        staged_selection: req.staged_selection,
        enumerate_max_rows: req.enumerate_max_rows,
        patience_saturation_ppm: req.patience_saturation_ppm,
        patience_hops: req.patience_hops,
        floor_prune: req.floor_prune,
        floor_greediness_ppm: req.floor_greediness_ppm,
        floor_clamp_min: req.floor_clamp_min,
        floor_prune_mode: req.floor_prune_mode,
        seed_depth_percent: req.seed_depth_percent,
        max_opportunistic_hops: req.max_opportunistic_hops,
    }
}

/// CEL text compiles ONCE, here, into the predicate IR the shards execute;
/// no shard ever sees CEL text.
fn search_filters(req: &SearchRequest, k: u32) -> Result<RequestFilters, Status> {
    let mut filters = RequestFilters::compile(&req.geo_filters, &req.filter)?;
    filters.enumerate_max_rows = req.enumerate_max_rows;
    filters.filter_strategy = req.filter_strategy;
    filters.enumerate_all = req.enumerate_all;
    filters.staged_selection = req.staged_selection;
    filters.patience_saturation_ppm = req.patience_saturation_ppm;
    filters.patience_hops = req.patience_hops;
    filters.floor_prune = req.floor_prune;
    filters.floor_k = Some(k);
    filters.floor_greediness_ppm = req.floor_greediness_ppm;
    filters.floor_clamp_min = req.floor_clamp_min;
    filters.share_first_lambda = req.share_first_lambda;
    filters.share_first_spare = req.share_first_spare;
    if let Some(m) = req.shard_beam_multiple {
        if !(m.is_finite() && m > 0.0) {
            return Err(Status::invalid_argument(
                "shard_beam_multiple must be finite and above zero",
            ));
        }
        if req.floor_prune == Some(true) {
            return Err(Status::invalid_argument(
                "shard_beam_multiple runs with no cutoff; leave floor_prune unset or false",
            ));
        }
    }
    filters.shard_beam_multiple = req.shard_beam_multiple;
    filters.widen_alone = req.widen_alone;
    filters.floor_prune_mode = crate::pb::FloorPruneMode::try_from(req.floor_prune_mode)
        .map_err(|_| Status::invalid_argument("unknown floor_prune_mode"))?;
    filters.seed_depth_percent = req.seed_depth_percent;
    filters.max_opportunistic_hops = req.max_opportunistic_hops;
    filters.include_rerank_candidate = req.include_rerank_candidate;
    Ok(filters)
}

/// Refuse a floor mode where the scan does not prune, or does not carry
/// what the request asks for.
fn check_floor_mode(filters: &RequestFilters, exact_fp32_scan: bool) -> Result<(), Status> {
    if exact_fp32_scan && filters.measures_cap() {
        let name = match filters.floor_prune_mode {
            FloorPruneMode::BoundedShared => "BOUNDED_SHARED",
            _ => "SEEDED_CAP",
        };
        return Err(Status::invalid_argument(format!(
            "floor_prune_mode {name} prunes a walk and cannot be combined with an exact fp32 scan"
        )));
    }
    if filters.include_rerank_candidate && filters.max_opportunistic_hops.is_some() {
        return Err(Status::invalid_argument(
            "floor_prune_mode BOUNDED_SHARED returns rows without rerank candidates and \
             cannot be combined with include_rerank_candidate",
        ));
    }
    Ok(())
}

/// The mode the rows of a pruning request were found under. The look past
/// each walk's end runs with a cap and without.
fn floor_mode_run(asked: FloorPruneMode, cap_dropped: bool) -> FloorPruneMode {
    match asked {
        FloorPruneMode::BoundedShared => FloorPruneMode::BoundedShared,
        FloorPruneMode::SeededCap if !cap_dropped => FloorPruneMode::SeededCap,
        _ => FloorPruneMode::LocalOnly,
    }
}

/// A response's `hits`: the top k, and under `BOUNDED_SHARED` its ranks and
/// the tagged rows beside it.
fn response_hits(
    filters: &RequestFilters,
    hits: Vec<ScoredHit>,
    opportunistic: Vec<ScoredHit>,
) -> Vec<ScoredHit> {
    if filters.floor_prune_mode == FloorPruneMode::BoundedShared {
        super::opportunistic::ranked(hits, opportunistic)
    } else {
        hits
    }
}

/// The unary fan-out's response: hits plus the shards' summed scan stats.
fn unary_search_response(
    request_id: String,
    result: FanoutResult,
    filters: &RequestFilters,
) -> SearchResponse {
    let (segments_total, segments_skipped) =
        result
            .shard_stats
            .iter()
            .flatten()
            .fold((0u32, 0u32), |(total, skipped), stats| {
                (
                    total.saturating_add(stats.segments_total),
                    skipped.saturating_add(stats.segments_skipped),
                )
            });
    let mut regimes = crate::vector::FilterRegimeCounts::default();
    let mut tail_enumerated_rows = 0u64;
    let mut patience_stopped = 0u32;
    let mut widest_beam = 0u32;
    let mut beam_doublings = 0u32;
    let mut entry_restarts = 0u32;
    let mut shards_floor_pruned = 0u32;
    for stats in result.shard_stats.iter().flatten() {
        regimes.add(crate::vector::FilterRegimeCounts::from_proto(
            stats.filter_regimes.as_ref(),
        ));
        tail_enumerated_rows = tail_enumerated_rows.saturating_add(stats.tail_enumerated_rows);
        patience_stopped = patience_stopped.saturating_add(stats.patience_stopped);
        widest_beam = widest_beam.max(stats.widest_beam);
        beam_doublings = beam_doublings.max(stats.beam_doublings);
        entry_restarts = entry_restarts.saturating_add(stats.entry_restarts);
        if stats.floor_pruned > 0 {
            shards_floor_pruned = shards_floor_pruned.saturating_add(1);
        }
    }
    SearchResponse {
        filter_regimes: regimes.to_proto(),
        tail_enumerated_rows,
        patience_stopped,
        widest_beam,
        beam_doublings,
        entry_restarts,
        shards_floor_pruned,
        segments_total,
        segments_skipped,
        request_id,
        hits: response_hits(filters, result.hits, result.opportunistic),
        groups: Vec::new(),
        chunk_floor: 0.0,
        parents_colocated: result.parents_colocated,
        seeded_cap_dropped: result.seeded_cap_dropped,
        seeded_cap_lowered: result.seeded_cap_lowered,
        ..Default::default()
    }
}

impl CoordinatorServiceImpl {
    pub(super) async fn rpc_phrase_search(
        &self,
        request: Request<crate::pb::PhraseSearchRequest>,
    ) -> Result<Response<Bm25SearchResponse>, Status> {
        crate::metrics::timed(Route::PhraseSearch, request, |request| async move {
            self.admit(&request.get_ref().collection)?;
            if let Some(snapshot) = self.request_snapshot() {
                return Box::pin(SearchService::phrase_search(
                    &snapshot,
                    crate::metrics::nested(request),
                ))
                .await;
            }
            let grpc_budget = crate::relay::grpc_timeout(request.metadata());
            let request = request.into_inner();
            let base = request
                .base
                .ok_or_else(|| Status::invalid_argument("PhraseSearchRequest.base is required"))?;
            let options = request.options.unwrap_or_default();
            let asks = request_policy::RequestAsks::from(&base);
            self.serve_request(asks, grpc_budget, |scoped| async move {
                let mut response = scoped.phrase_search_in_scope(base, options).await?;
                response.set_outcome(scoped.disclosed_outcome()?);
                Ok(Response::new(response))
            })
            .await
        })
        .await
    }

    async fn phrase_search_in_scope(
        &self,
        base: Bm25SearchRequest,
        options: crate::pb::PhraseSearchOptions,
    ) -> Result<Bm25SearchResponse, Status> {
        let k = self.resolve_k(base.k)?;
        if base.min_score.is_nan() || base.min_score == f32::NEG_INFINITY {
            return Err(Status::invalid_argument(
                "min_score must be finite (NaN and -inf are not valid floors)",
            ));
        }
        let weight_per_token = if options.weight_per_token == 0.0 {
            1.0
        } else {
            options.weight_per_token
        };
        let max_weight = if options.max_weight == 0.0 {
            3.0
        } else {
            options.max_weight
        };
        let filter = crate::cel::compile_filter(&base.filter)?;
        let projections = compile_projections(&base.projections)?;
        let (hits, facets, range_facets, stats, cardinality, _) = self
            .fanout_phrase(
                &base,
                k,
                (weight_per_token, max_weight),
                &projections,
                filter.as_ref(),
            )
            .await?;
        let kth_best = if hits.len() == k as usize {
            hits.last()
                .map(|hit| crate::bm25::floor_seed(hit.score))
                .unwrap_or(0.0)
        } else {
            0.0
        };
        Ok(Bm25SearchResponse {
            execution_details_redacted: false,
            field_details_redacted: false,
            segments_total: 0,
            segments_skipped: 0,
            hits,
            kth_best,
            facets,
            range_facets,
            stats,
            cardinality,
            phrase_routing: Vec::new(),
            prefix_expansions: Vec::new(),
            synonym_expansions: Vec::new(),
            ..Default::default()
        })
    }
}

#[cfg(test)]
#[path = "rpc_query_tests.rs"]
mod tests;
