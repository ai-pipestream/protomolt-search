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
            let grpc_budget = crate::relay::grpc_timeout(request.metadata());
            let req = request.into_inner();
            access::require_vector_field(&req.field, &req.embedding_model)?;
            let asks = request_policy::RequestAsks::from(&req);
            self.serve_request(asks, grpc_budget, |scoped| async move {
                let search = |scoped: Self| {
                    let req = req.clone();
                    async move { scoped.execute_hybrid_with_evidence(req).await }
                };
                let (mut response, _) = scoped.run_confirmed(search).await?;
                response.set_outcome(scoped.disclosed_outcome()?);
                Ok(Response::new(response))
            })
            .await
        })
        .await
    }

    /// The hybrid search of an admitted request, with what its vector
    /// scan did.
    pub(crate) async fn execute_hybrid_with_evidence(
        &self,
        mut req: HybridSearchRequest,
    ) -> Result<(HybridSearchResponse, DenseScanExecution), Status> {
        if let Some(boosted) = self.boosted_hybrid_at_one_version(&req).await? {
            return Ok(boosted);
        }
        if !req.field.is_empty() {
            let named = self.for_vector_field(&req.field, &req.embedding_model)?;
            req.field.clear();
            return Box::pin(named.execute_hybrid_with_evidence(req)).await;
        }
        self.vector_field()?;
        let k = self.resolve_k(req.k)?;
        validate_hybrid_rpc_query(&req)?;
        let request_id = Self::next_hybrid_request_id(&req.request_id);
        let filters = self.hybrid_rpc_filters(&req, k)?;
        let legs = hybrid_rpc_legs(&self.knobs, &req, k)?;
        let runs_vector = matches!(
            legs.fusion_mode,
            FusionMode::Cascade | FusionMode::Unspecified
        ) || legs.vector_weight != 0.0;
        let rows = self
            .check_hybrid_raw_controls(&req, legs, &filters, runs_vector)
            .await?;
        let ((mut hits, mut cascade_hits), mut debug, mut exec, expansions) = match legs.fusion_mode
        {
            FusionMode::Cascade | FusionMode::Unspecified => {
                let query = CascadeQuery::from_request(
                    &request_id,
                    &req,
                    k,
                    legs.min_vector_score,
                    &filters,
                )?;
                let answer = self.fanout_cascade_with_terms(query).await?;
                let hits = (Vec::new(), answer.hits);
                (hits, answer.debug, answer.exec, answer.expansions)
            }
            _ => {
                let query = HybridQuery::from_request(&request_id, &req, k, legs, &filters)?;
                let answer = self.fanout_hybrid_with_terms(query).await?;
                let hits = (answer.hits, Vec::new());
                (hits, answer.debug, answer.exec, answer.expansions)
            }
        };
        if exec.evidence.rows == 0 {
            exec.evidence.rows = rows;
        }
        if runs_vector && req.enumerate_all {
            crate::dense_execution::verify_exhaustive_scan(
                crate::dense_execution::Route::EnumerateAll,
                &exec.evidence,
            )
            .map_err(dense_status)?;
        }
        if let Some(boost) = &req.boost {
            self.ruling_out(self.vector_scan_mask(filters.tree.as_ref()))
                .apply_boost(
                    boost,
                    req.analysis.as_ref(),
                    &mut hits,
                    &mut cascade_hits,
                    &mut debug,
                )
                .await?;
        }
        Ok((
            HybridSearchResponse {
                request_id,
                hits,
                cascade_hits,
                debug,
                prefix_expansions: expansions.prefixes,
                synonym_expansions: expansions.synonyms,
                ..Default::default()
            },
            exec,
        ))
    }

    /// A boosted search whose legs and boost all read the versions pinned
    /// here: they read their statistics apart. None without a boost, and within
    /// a request that pinned them. When a shard names no rows, the versions are
    /// read again at the end. Rows numbered anew under the search, or changed
    /// under one that names none, are pinned again once.
    async fn boosted_hybrid_at_one_version(
        &self,
        req: &HybridSearchRequest,
    ) -> Result<Option<(HybridSearchResponse, DenseScanExecution)>, Status> {
        if req.boost.is_none() || self.query_read_versions.is_some() {
            return Ok(None);
        }
        let filters = RequestFilters::compile(&req.geo_filters, &req.filter)?;
        let mask = self.vector_scan_mask(filters.tree.as_ref());
        let mut last = false;
        loop {
            let (pinned, reads) = self.pin_whole_read(mask.as_ref()).await?;
            let answer = Box::pin(pinned.execute_hybrid_with_evidence(req.clone())).await;
            // Beside a relay the identities of the hits are refused in words of
            // their own when a shard moved.
            let again = |error: &Status| {
                is_stale_stats(error)
                    || !pinned.reads_at_pin && error.code() == tonic::Code::FailedPrecondition
            };
            let answer = match answer {
                Ok(answer) => {
                    let whole = pinned.check_whole_read(mask.as_ref(), &reads).await;
                    whole.map(|()| answer)
                }
                refused => refused,
            };
            match answer {
                Err(error) if !last && again(&error) => last = true,
                answered => return answered.map(Some),
            }
        }
    }

    async fn check_hybrid_raw_controls(
        &self,
        req: &HybridSearchRequest,
        legs: HybridLegs,
        filters: &RequestFilters,
        runs_vector: bool,
    ) -> Result<u64, Status> {
        let raw = raw_hybrid_controls(req);
        if runs_vector {
            if raw.has_any() {
                // Whether the vector leg streams depends on what they hold.
                self.ensure_shard_vector_rows().await?;
            }
            let streaming = legs.fusion_mode == FusionMode::Decomposed
                || self.hybrid_vector_leg_streams(legs, filters);
            self.validate_hybrid_raw_dense_controls(&raw, streaming)
                .await
        } else {
            crate::dense_execution::validate_raw_controls(&raw, None).map_err(dense_status)?;
            Ok(0)
        }
    }

    fn next_hybrid_request_id(request_id: &str) -> String {
        if request_id.is_empty() {
            format!(
                "req-{}-{}",
                std::process::id(),
                REQUEST_COUNTER.fetch_add(1, AtomicOrdering::Relaxed)
            )
        } else {
            request_id.to_string()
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
        filters.floor_prune = req.floor_prune;
        filters.floor_k = Some(k);
        filters.floor_greediness_ppm = req.floor_greediness_ppm;
        filters.floor_clamp_min = req.floor_clamp_min;
        filters.include_rerank_candidate = req.include_rerank_candidate;
        Ok(filters)
    }
}

fn raw_hybrid_controls(req: &HybridSearchRequest) -> crate::dense_execution::RawDenseControls {
    crate::dense_execution::RawDenseControls {
        collapse_parents: false,
        filter_strategy: req.filter_strategy,
        enumerate_all: req.enumerate_all,
        staged_selection: req.staged_selection,
        enumerate_max_rows: req.enumerate_max_rows,
        patience_saturation_ppm: req.patience_saturation_ppm,
        patience_hops: req.patience_hops,
        floor_prune: req.floor_prune,
        floor_greediness_ppm: req.floor_greediness_ppm,
        floor_clamp_min: req.floor_clamp_min,
        floor_prune_mode: 0,
        seed_depth_percent: None,
        max_opportunistic_hops: None,
    }
}

fn validate_hybrid_rpc_query(req: &HybridSearchRequest) -> Result<(), Status> {
    if req.text.is_empty() && req.prefixes.is_empty() {
        return Err(Status::invalid_argument(
            "hybrid search requires query text or a term prefix",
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

fn hybrid_rpc_legs(
    knobs: &crate::diagnostics::Knobs,
    req: &HybridSearchRequest,
    k: u32,
) -> Result<HybridLegs, Status> {
    let options = req.legs.as_ref().cloned().unwrap_or_default();
    let rrf_k = if options.rrf_k == 0.0 {
        fusion::DEFAULT_RRF_K
    } else if options.rrf_k.is_finite() && options.rrf_k > 0.0 {
        f64::from(options.rrf_k)
    } else {
        return Err(Status::invalid_argument(format!(
            "rrf_k must be finite and > 0; got {}",
            options.rrf_k
        )));
    };
    knobs.check_depth(options.leg_k, "leg_k")?;
    // Weights: absent = 1.0; an explicit 0 disables the leg (the
    // proto documents which modes support that).
    let vector_weight = options.vector_weight.unwrap_or(1.0);
    let bm25_weight = options.bm25_weight.unwrap_or(1.0);
    validate_hybrid_rpc_options(&options, vector_weight, bm25_weight)?;
    let max_k = knobs.coordinator_max_k();
    let leg_k = if options.leg_k == 0 {
        let default_rrf = rrf_k.ceil().min(f64::from(max_k)) as u32;
        k.max(default_rrf).min(max_k)
    } else {
        options.leg_k.max(k)
    };
    if !matches!(
        options.fusion_mode(),
        FusionMode::Cascade | FusionMode::Unspecified
    ) {
        knobs.check_depth(leg_k, "leg_k")?;
    }
    let legs = HybridLegs {
        leg_k,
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
