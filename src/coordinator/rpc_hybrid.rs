//! Hybrid RPC admission, option defaults, and response assembly.

use super::*;

impl CoordinatorServiceImpl {
    pub(super) async fn rpc_hybrid_search(
        &self,
        request: Request<HybridSearchRequest>,
    ) -> Result<Response<HybridSearchResponse>, Status> {
        crate::metrics::timed(Route::HybridSearch, request, |request| async move {
            self.admit(&request.get_ref().collection)?;
            if let Some(snapshot) = self.request_snapshot() {
                return Box::pin(SearchService::hybrid_search(
                    &snapshot,
                    crate::metrics::nested(request),
                ))
                .await;
            }
            self.execute_hybrid_rpc(request.into_inner())
                .await
                .map(Response::new)
        })
        .await
    }

    async fn execute_hybrid_rpc(
        &self,
        req: HybridSearchRequest,
    ) -> Result<HybridSearchResponse, Status> {
        let k = self.resolve_k(req.k)?;
        validate_hybrid_rpc_query(&req)?;
        let request_id = if req.request_id.is_empty() {
            format!(
                "req-{}-{}",
                std::process::id(),
                REQUEST_COUNTER.fetch_add(1, AtomicOrdering::Relaxed)
            )
        } else {
            req.request_id.clone()
        };
        let filters = self.hybrid_rpc_filters(&req, k)?;
        let legs = hybrid_rpc_legs(&req, k)?;
        self.hybrid_dense_plan(&req, legs.fusion_mode).await?;
        let (mut hits, mut cascade_hits, mut debug) = match legs.fusion_mode {
            FusionMode::Cascade | FusionMode::Unspecified => {
                let (cascade_hits, debug) = self
                    .fanout_cascade_with_terms(CascadeQuery::from_request(
                        &request_id,
                        &req,
                        k,
                        legs.min_vector_score,
                        &filters,
                    )?)
                    .await?;
                (Vec::new(), cascade_hits, debug)
            }
            _ => {
                let (hits, debug) = self
                    .fanout_hybrid_with_terms(HybridQuery::from_request(
                        &request_id,
                        &req,
                        k,
                        legs,
                        &filters,
                    )?)
                    .await?;
                (hits, Vec::new(), debug)
            }
        };
        if let Some(boost) = &req.boost {
            self.apply_boost(
                boost,
                req.analysis.as_ref(),
                &mut hits,
                &mut cascade_hits,
                &mut debug,
            )
            .await?;
        }
        Ok(HybridSearchResponse {
            request_id,
            hits,
            cascade_hits,
            debug,
        })
    }

    /// The vector leg's dense controls run only as a resolved plan. Fused
    /// legs return no per-shard receipt, so a plan that must certify
    /// enumeration of every admitted row is refused here. Only CASCADE runs
    /// its vector leg through the dense fan-out; the fused modes' shard legs
    /// carry no dense controls, so naming any there is refused rather than
    /// dropped.
    async fn hybrid_dense_plan(
        &self,
        req: &HybridSearchRequest,
        fusion: FusionMode,
    ) -> Result<(), Status> {
        let controls = dense_execution::DirectControls {
            enumerate_all: req.enumerate_all,
            filter_strategy: req.filter_strategy,
            patience: req.patience_hops.is_some(),
            staged: req.staged_selection,
        };
        let plan = self.direct_dense_plan(controls, req.vector.len()).await?;
        let cascade = matches!(fusion, FusionMode::Cascade | FusionMode::Unspecified);
        match plan {
            Some(_) if !cascade => Err(Status::failed_precondition(format!(
                "{} fusion runs each shard's own dense search and carries no dense \
                 controls; filter_strategy and enumerate_all are served by CASCADE fusion \
                 or a single dense leaf",
                fusion.as_str_name()
            ))),
            Some(plan) if !plan.approximate() => Err(Status::failed_precondition(
                "HybridSearch cannot certify enumeration of every admitted row: its vector \
                 leg returns no per-shard receipt",
            )),
            _ => Ok(()),
        }
    }

    fn hybrid_rpc_filters(
        &self,
        req: &HybridSearchRequest,
        k: u32,
    ) -> Result<RequestFilters, Status> {
        // Compile one filter tree for both retrieval legs.
        let mut filters = RequestFilters::compile(&req.geo_filters, &req.filter)?;
        filters.enumerate_max_rows = req.enumerate_max_rows;
        filters.filter_strategy = req.filter_strategy;
        filters.enumerate_all = req.enumerate_all;
        filters.staged_selection = req.staged_selection;
        filters.patience_saturation_ppm = req.patience_saturation_ppm;
        filters.patience_hops = req.patience_hops;
        filters.finish_settle_us = req.finish_settle_us;
        filters.finish_deadline_us = req.finish_deadline_us;
        filters.floor_prune = req.floor_prune;
        filters.floor_k = Some(k);
        filters.floor_greediness_ppm = req.floor_greediness_ppm;
        filters.floor_clamp_min = req.floor_clamp_min;
        filters.include_rerank_candidate = req.include_rerank_candidate;
        let _ = self.resolve_finish_windows(&filters)?;
        Ok(filters)
    }
}

fn validate_hybrid_rpc_query(req: &HybridSearchRequest) -> Result<(), Status> {
    if req.text.is_empty() {
        return Err(Status::invalid_argument(
            "hybrid search requires query text",
        ));
    }
    if req.vector.is_empty() {
        return Err(Status::invalid_argument(
            "hybrid search requires a query vector",
        ));
    }
    if req.vector.iter().any(|x| !x.is_finite()) {
        return Err(Status::invalid_argument(
            "query vector has non-finite coordinates",
        ));
    }
    Ok(())
}

fn hybrid_rpc_legs(req: &HybridSearchRequest, k: u32) -> Result<HybridLegs, Status> {
    let options = req.legs.as_ref().cloned().unwrap_or_default();
    let rrf_k = if options.rrf_k == 0.0 {
        fusion::DEFAULT_RRF_K
    } else {
        f64::from(options.rrf_k)
    };
    // Weights: absent = 1.0; an explicit 0 disables the leg (the
    // proto documents which modes support that).
    let vector_weight = options.vector_weight.unwrap_or(1.0);
    let bm25_weight = options.bm25_weight.unwrap_or(1.0);
    validate_hybrid_rpc_options(&options, vector_weight, bm25_weight)?;
    let legs = HybridLegs {
        leg_k: if options.leg_k == 0 {
            k.max(rrf_k as u32)
        } else {
            options.leg_k.max(k)
        },
        vector_weight,
        bm25_weight,
        rrf_k,
        fusion_mode: options.fusion_mode(),
        normalization: match options.normalization() {
            crate::pb::ScoreNormalization::ZScore => fusion::Normalization::ZScore,
            crate::pb::ScoreNormalization::None => fusion::Normalization::None,
            _ => fusion::Normalization::MinMax,
        },
        combination: match options.combination() {
            crate::pb::ScoreCombination::Geometric => fusion::Combination::Geometric,
            crate::pb::ScoreCombination::Harmonic => fusion::Combination::Harmonic,
            _ => fusion::Combination::Arithmetic,
        },
        min_vector_score: options.min_vector_score,
    };
    Ok(legs)
}

fn validate_hybrid_rpc_options(
    options: &crate::pb::HybridLegOptions,
    vector_weight: f32,
    bm25_weight: f32,
) -> Result<(), Status> {
    if vector_weight == 0.0 && bm25_weight == 0.0 {
        return Err(Status::invalid_argument(
            "both legs disabled: at least one of vector_weight/bm25_weight must be nonzero",
        ));
    }
    if options.fusion_mode() == FusionMode::TwoLevel && (vector_weight == 0.0 || bm25_weight == 0.0)
    {
        return Err(Status::invalid_argument(
            "TWO_LEVEL cannot disable a leg (its node wire format cannot distinguish \
                 0 from unset); use GLOBAL_RANK or SCORE_BLEND",
        ));
    }
    // The decomposed floor algebra divides by vector_weight and
    // scales bounds by bm25_weight; both must be strictly positive
    // (a single-leg query belongs to GLOBAL_RANK or SCORE_BLEND).
    if options.fusion_mode() == FusionMode::Decomposed
        && !(vector_weight > 0.0
            && vector_weight.is_finite()
            && bm25_weight > 0.0
            && bm25_weight.is_finite())
    {
        return Err(Status::invalid_argument(
            "DECOMPOSED requires finite leg weights > 0 for both legs",
        ));
    }
    if options.min_vector_score.is_nan() {
        return Err(Status::invalid_argument("min_vector_score must not be NaN"));
    }
    // A floor on the vector leg's score cannot be met by a query that
    // does not run the vector leg. Fusion would drop every hit and
    // return an empty result set, which reads as "nothing matched"
    // rather than "you asked for two contradictory things".
    if options.min_vector_score > 0.0 && vector_weight == 0.0 {
        return Err(Status::invalid_argument(
            "min_vector_score is set but the vector leg is disabled (vector_weight 0); \
                 no hit can carry a qualifying vector score",
        ));
    }
    Ok(())
}
