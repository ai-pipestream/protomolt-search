//! Filter/lexical/vector bitmap, boolean evaluation, and aggregation RPCs.

use super::backend_rows::check_built_from;
use crate::node::*;

impl NodeServiceImpl {
    pub(super) async fn handle_resolve_filter_bitmap(
        &self,
        request: Request<crate::pb::FilterBitmapRequest>,
    ) -> Result<Response<crate::pb::FilterBitmapResponse>, Status> {
        crate::metrics::timed(Route::ResolveFilterBitmap, request, |request| async move {
            let req = request.into_inner();
            let service = self.clone();
            tokio::task::spawn_blocking(move || service.run_filter_bitmap(&req))
                .await
                .map_err(|e| Status::internal(format!("filter bitmap task failed: {e}")))?
                .map(Response::new)
        })
        .await
    }

    fn run_filter_bitmap(
        &self,
        req: &crate::pb::FilterBitmapRequest,
    ) -> Result<crate::pb::FilterBitmapResponse, Status> {
        let scope = crate::visibility::VisibilityScope::new(req.visibility.as_ref())?;
        let filter =
            crate::visibility::intersect_filter(req.visibility.as_ref(), req.filter.clone())?;
        let geo_regions = validate_geo_filters(&req.geo_filters)?;
        let guard = read_shard(&self.state);
        let recorded = match &req.built_from {
            Some(record) => check_built_from(&guard, self.config.slot_offset, record)?,
            None => None,
        };
        let (geo_columns_known, filter_columns_known) =
            filter_known_flags(guard.bm25.as_ref(), &req.geo_filters, req.filter.as_ref());
        let (_, visibility_columns_known) = filter_known_flags(
            guard.bm25.as_ref(),
            &[],
            req.visibility
                .as_ref()
                .and_then(|view| view.filter.as_ref()),
        );
        // Without a filter every live row is a member, those of a shard
        // that holds vectors and no documents included.
        let label_count = if filter.is_none() && req.geo_filters.is_empty() {
            usize::try_from(physical_rows(&guard))
                .map_err(|_| Status::internal("shard row count does not fit usize"))?
        } else {
            guard
                .bm25
                .as_ref()
                .map_or(0, |store| store.next_doc_id() as usize)
        };
        let (_, allow, prune) = resolve_shard_filters(
            guard.bm25.as_ref(),
            guard.live_docs.words(),
            label_count,
            ShardFilterInputs {
                geo: &req.geo_filters,
                regions: &geo_regions,
                tree: filter.as_ref(),
            },
            self.knobs.segment_pruning(),
            None,
        )?;
        let allow = allow.unwrap_or_else(|| crate::boolean_bits::Bits::full(label_count));
        let mut bits = vec![0u8; label_count.div_ceil(8)];
        // The backend may know a row past the recorded ones as another
        // shard's.
        let known = recorded.unwrap_or(u64::MAX);
        for position in allow.iter().take_while(|&at| (at as u64) < known) {
            bits[position / 8] |= 1 << (position % 8);
        }
        Ok(crate::pb::FilterBitmapResponse {
            stats_epoch: guard.stats_epoch,
            stats_incarnation: guard.stats_incarnation.bytes()?,
            visibility_fingerprint: scope.fingerprint().to_vec(),
            visibility_columns_known,
            base_label: self.config.slot_offset,
            label_count: label_count as u64,
            bits,
            geo_columns_known,
            filter_columns_known,
            segments_total: prune.segments_total,
            segments_skipped: prune.segments_skipped,
        })
    }

    fn resolve_visibility_bits(
        &self,
        guard: &ShardState,
        label_count: usize,
        view_filter: Option<&crate::pb::FilterExpr>,
    ) -> Result<Option<crate::boolean_bits::Bits>, Status> {
        let Some(filter) = view_filter else {
            return Ok(None);
        };
        Ok(resolve_shard_filters(
            guard.bm25.as_ref(),
            guard.live_docs.words(),
            label_count,
            ShardFilterInputs {
                geo: &[],
                regions: &[],
                tree: Some(filter),
            },
            self.knobs.segment_pruning(),
            None,
        )?
        .1)
    }

    fn collect_lexical_bitmap(
        &self,
        shard: &Bm25Shard,
        index: &dyn Bm25Index,
        guard: &ShardState,
        visible: Option<&crate::boolean_bits::Bits>,
        label_count: usize,
        terms: &[String],
    ) -> (Vec<u8>, crate::segment_prune::PruneStats) {
        let pruning = self.knobs.segment_pruning();
        let (masked, prune) = match shard {
            Bm25Shard::Segmented(segmented) => {
                let lacking = segmented.parts_lacking_terms(0, terms);
                let skipped = lacking.iter().filter(|&&lacks| lacks).count() as u32;
                let stats = crate::segment_prune::PruneStats {
                    segments_total: lacking.len() as u32,
                    segments_skipped: if pruning { skipped } else { 0 },
                };
                let masked = (pruning && skipped > 0).then(|| {
                    segmented.masked(lacking.iter().map(|&lacks| !lacks).collect::<Arc<[bool]>>())
                });
                (masked, stats)
            }
            _ => (None, crate::segment_prune::PruneStats::default()),
        };
        let index: &dyn Bm25Index = match masked.as_ref() {
            Some(masked) => masked,
            None => index,
        };
        let mut bits = vec![0u8; label_count.div_ceil(8)];
        for term in terms {
            index.for_each_doc_tf(term, &mut |doc_id, _tf| {
                let position = doc_id as usize;
                if position < label_count
                    && !guard.live_docs.is_deleted(position)
                    && visible.is_none_or(|allowed| allowed.test(position))
                {
                    bits[position / 8] |= 1 << (position % 8);
                }
            });
        }
        (bits, prune)
    }

    pub(super) async fn handle_resolve_lexical_bitmap(
        &self,
        request: Request<LexicalBitmapRequest>,
    ) -> Result<Response<MembershipBitmapResponse>, Status> {
        let req = request.into_inner();
        let service = self.clone();
        tokio::task::spawn_blocking(move || service.run_lexical_bitmap(&req))
            .await
            .map_err(|e| Status::internal(format!("lexical bitmap task failed: {e}")))?
            .map(Response::new)
    }

    fn run_lexical_bitmap(
        &self,
        req: &LexicalBitmapRequest,
    ) -> Result<MembershipBitmapResponse, Status> {
        let scope = crate::visibility::VisibilityScope::new(req.visibility.as_ref())?;
        let guard = read_shard(&self.state);
        let view_filter = req
            .visibility
            .as_ref()
            .and_then(|view| view.filter.as_ref());
        let (_, visibility_columns_known) =
            filter_known_flags(guard.bm25.as_ref(), &[], view_filter);
        guard.check_query_analysis("body", req.analysis_fingerprint)?;
        let Some(shard) = guard.bm25.as_ref() else {
            return Ok(MembershipBitmapResponse {
                vector_binding: None,
                visibility_fingerprint: scope.fingerprint().to_vec(),
                visibility_columns_known,
                segments_total: 0,
                segments_skipped: 0,
                base_label: self.config.slot_offset,
                label_count: 0,
                bits: Vec::new(),
                stats_epoch: guard.stats_epoch,
                stats_incarnation: guard.stats_incarnation.bytes()?,
            });
        };
        let index = shard.as_index();
        let label_count = usize::try_from(shard.next_doc_id())
            .map_err(|_| Status::resource_exhausted("lexical row count does not fit usize"))?;
        let visible = self.resolve_visibility_bits(&guard, label_count, view_filter)?;
        let (bits, prune) = self.collect_lexical_bitmap(
            shard,
            index,
            &guard,
            visible.as_ref(),
            label_count,
            &req.terms,
        );
        Ok(MembershipBitmapResponse {
            vector_binding: None,
            visibility_fingerprint: scope.fingerprint().to_vec(),
            visibility_columns_known,
            base_label: self.config.slot_offset,
            label_count: label_count as u64,
            bits,
            stats_epoch: guard.stats_epoch,
            stats_incarnation: guard.stats_incarnation.bytes()?,
            segments_total: prune.segments_total,
            segments_skipped: prune.segments_skipped,
        })
    }

    pub(super) async fn handle_resolve_vector_bitmap(
        &self,
        request: Request<VectorBitmapRequest>,
    ) -> Result<Response<MembershipBitmapResponse>, Status> {
        let req = request.into_inner();
        let service = self.clone();
        tokio::task::spawn_blocking(move || service.run_vector_bitmap(&req))
            .await
            .map_err(|e| Status::internal(format!("vector bitmap task failed: {e}")))?
            .map(Response::new)
    }

    fn run_vector_bitmap(
        &self,
        req: &VectorBitmapRequest,
    ) -> Result<MembershipBitmapResponse, Status> {
        let scope = crate::visibility::VisibilityScope::new(req.visibility.as_ref())?;
        let guard = read_shard(&self.state);
        let vector_binding = guard.vector_binding(&req.field, &req.embedding_model)?;
        let view_filter = req
            .visibility
            .as_ref()
            .and_then(|view| view.filter.as_ref());
        let (_, visibility_columns_known) =
            filter_known_flags(guard.bm25.as_ref(), &[], view_filter);
        let label_count = guard.index.as_ref().map_or(0, VectorIndex::len);
        let visible = self.resolve_visibility_bits(&guard, label_count, view_filter)?;
        let documents = guard
            .bm25
            .as_ref()
            .map_or(0, |store| store.next_doc_id() as usize);
        let mut bits = vec![0u8; label_count.div_ceil(8)];
        for (base, rows) in guard
            .index
            .as_ref()
            .map_or_else(Vec::new, VectorIndex::vector_rows)
        {
            for position in base..base.saturating_add(rows).min(label_count) {
                if !guard.live_docs.is_deleted(position)
                    && (req.visibility.is_none() || position < documents)
                    && visible
                        .as_ref()
                        .is_none_or(|allowed| allowed.test(position))
                {
                    bits[position / 8] |= 1 << (position % 8);
                }
            }
        }
        Ok(MembershipBitmapResponse {
            vector_binding,
            visibility_fingerprint: scope.fingerprint().to_vec(),
            visibility_columns_known,
            segments_total: 0,
            segments_skipped: 0,
            base_label: self.config.slot_offset,
            label_count: label_count as u64,
            bits,
            stats_epoch: guard.stats_epoch,
            stats_incarnation: guard.stats_incarnation.bytes()?,
        })
    }

    pub(super) async fn handle_evaluate_boolean(
        &self,
        request: Request<crate::pb::BooleanShardRequest>,
    ) -> Result<Response<crate::pb::BooleanShardResponse>, Status> {
        crate::metrics::timed(Route::EvaluateBoolean, request, |request| async move {
            let req = request.into_inner();
            // An FP32 leaf scores on a lane, held across the evaluation.
            let exact = req.leaves.iter().any(|leaf| {
                matches!(
                    leaf.leaf.as_ref(),
                    Some(crate::pb::boolean_plan_leaf::Leaf::Dense(dense)) if dense.exact_fp32
                )
            });
            let lane = match exact {
                true => Some(self.exact_lanes.hold().await?),
                false => None,
            };
            let service = self.clone();
            tokio::task::spawn_blocking(move || service.run_evaluate_boolean(req, lane.as_ref()))
                .await
                .map_err(|e| Status::internal(format!("boolean evaluation task failed: {e}")))?
                .map(Response::new)
        })
        .await
    }

    pub(super) async fn handle_aggregate_shard(
        &self,
        request: Request<crate::pb::AggregateShardRequest>,
    ) -> Result<Response<crate::pb::AggregateShardResponse>, Status> {
        crate::metrics::timed(Route::AggregateShard, request, |request| async move {
            let req = request.into_inner();
            let service = self.clone();
            tokio::task::spawn_blocking(move || {
                let guard = read_shard(&service.state);
                service.run_aggregate_shard(&guard, req, None)
            })
            .await
            .map_err(|e| Status::internal(format!("aggregation task failed: {e}")))?
            .map(Response::new)
        })
        .await
    }

    pub(super) async fn handle_quantile_counts(
        &self,
        request: Request<crate::pb::QuantileCountsRequest>,
    ) -> Result<Response<crate::pb::QuantileCountsResponse>, Status> {
        crate::metrics::timed(Route::QuantileCounts, request, |request| async move {
            let req = request.into_inner();
            let service = self.clone();
            tokio::task::spawn_blocking(move || service.run_quantile_counts(&req))
                .await
                .map_err(|e| Status::internal(format!("quantile count task failed: {e}")))?
                .map(Response::new)
        })
        .await
    }

    fn run_quantile_counts(
        &self,
        req: &crate::pb::QuantileCountsRequest,
    ) -> Result<crate::pb::QuantileCountsResponse, Status> {
        let scope = crate::visibility::VisibilityScope::new(req.visibility.as_ref())?;
        let filter =
            crate::visibility::intersect_filter(req.visibility.as_ref(), req.filter.clone())?;
        let geo_regions = validate_geo_filters(&req.geo_filters)?;
        refuse_unfit_boolean_round(req)?;
        let guard = read_shard(&self.state);
        crate::stats_identity::StatsClaim::required(
            req.expected_stats_epoch,
            &req.expected_stats_incarnation,
        )?;
        let (read, stats_epoch) = guard.rows_and_epoch(
            AsOf::named(req.as_of.as_ref(), self.config.slot_offset),
            req.expected_stats_epoch,
            &req.expected_stats_incarnation,
        )?;
        let (_, visibility_columns_known) = filter_known_flags(
            guard.bm25.as_ref(),
            &[],
            req.visibility
                .as_ref()
                .and_then(|view| view.filter.as_ref()),
        );
        // A Boolean round: the tree owns membership, resolved again on this
        // shard under the same guard the counts read through.
        let (offset, prune) = (self.config.slot_offset, self.knobs.segment_pruning());
        let membership = match req.boolean.as_ref() {
            Some(plan) => Some(evaluate_boolean_membership(&guard, plan, offset, prune)?.members),
            None => None,
        };
        let Some(store) = guard.bm25.as_ref() else {
            return Ok(crate::pb::QuantileCountsResponse {
                stats_epoch,
                stats_incarnation: guard.stats_incarnation.bytes()?,
                visibility_fingerprint: scope.fingerprint().to_vec(),
                visibility_columns_known,
                counts: vec![0; req.targets.len()],
            });
        };
        let exprs = resolve_quantile_exprs(store, &req.exprs, &req.targets)?;
        let pass = self.admitted_doc_pass(
            store,
            DocPassSpec {
                geo_filters: &req.geo_filters,
                geo_regions: &geo_regions,
                filter: filter.as_ref(),
                doc_ids: req.restrict_doc_ids.then_some(req.doc_ids.as_slice()),
                read: &read,
            },
        )?;
        let counts = count_quantile_targets(&pass, membership.as_ref(), &exprs, &req.targets);
        Ok(crate::pb::QuantileCountsResponse {
            stats_epoch,
            stats_incarnation: guard.stats_incarnation.bytes()?,
            visibility_fingerprint: scope.fingerprint().to_vec(),
            visibility_columns_known,
            counts,
        })
    }
}

type ResolvedQuantileExpr = Option<(crate::values::ResolvedValue, crate::pb::AggregateValueType)>;

fn resolve_quantile_exprs(
    store: &Bm25Shard,
    specs: &[crate::pb::CompiledPercentile],
    targets: &[crate::pb::QuantileTarget],
) -> Result<Vec<ResolvedQuantileExpr>, Status> {
    let mut exprs = Vec::with_capacity(specs.len());
    for spec in specs {
        exprs.push(resolve_rankable(
            store,
            spec.expr.as_ref(),
            &spec.name,
            "percentile",
        )?);
    }
    for target in targets {
        if target.expr_index as usize >= exprs.len() {
            return Err(Status::internal(
                "quantile target refers past the expression list",
            ));
        }
    }
    Ok(exprs)
}

/// Refuse a Boolean round that also names filters or ids, or whose tree is of
/// another version than the round.
fn refuse_unfit_boolean_round(req: &crate::pb::QuantileCountsRequest) -> Result<(), Status> {
    let Some(plan) = req.boolean.as_ref() else {
        return Ok(());
    };
    if req.filter.is_some() || !req.geo_filters.is_empty() || req.restrict_doc_ids {
        return Err(Status::invalid_argument(
            "quantile round: a Boolean membership excludes filters and an id allowlist",
        ));
    }
    if plan.as_of != req.as_of {
        return Err(Status::invalid_argument(
            "quantile round: the Boolean tree names another as_of than the round",
        ));
    }
    Ok(())
}

fn count_quantile_targets(
    pass: &AdmittedDocPass<'_>,
    membership: Option<&crate::boolean_bits::Bits>,
    exprs: &[ResolvedQuantileExpr],
    targets: &[crate::pb::QuantileTarget],
) -> Vec<u64> {
    let mut counts = vec![0u64; targets.len()];
    let mut bits_of = vec![None; exprs.len()];
    for doc in pass.prune.admitted_slots(pass.rows) {
        if !pass.admits(doc, membership) {
            continue;
        }
        for (slot, resolved) in bits_of.iter_mut().zip(exprs) {
            *slot = match resolved {
                Some((rv, vtype)) => {
                    crate::values::eval(rv, doc, &pass.cols).and_then(|v| rankable_bits(v, *vtype))
                }
                None => None,
            };
        }
        for (count, t) in counts.iter_mut().zip(targets) {
            if bits_of[t.expr_index as usize].is_some_and(|bits| bits <= t.threshold_bits) {
                *count += 1;
            }
        }
    }
    counts
}
