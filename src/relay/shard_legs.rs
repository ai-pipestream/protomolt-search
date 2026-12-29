//! The hybrid legs composed over a relay's children.

use tonic::{Request, Response, Status};

use crate::coordinator::{CoordinatorServiceImpl, RequestFilters};
use crate::fusion::{LegBudget, LegCut};
use crate::metrics::Route;
use crate::pb::{ShardLegsRequest, ShardLegsResponse, TermStatsRequest, TermStatsResponse};
use crate::placement::ShardMask;
use crate::query_status::{may_degrade, shard_reason};
use crate::stats_identity::{stale_stats_epoch_status, StatsClaim};

use super::fanout::{fan_out, Opened};
use super::merge_util::KnownFlags;
use super::rows_versions::RowsVersions;
use super::shard_scan::{add_scan_stats, check_child_part_stats, clear_part_counts};
use super::{grpc_timeout, RelayService};

type Binding = Option<Option<crate::pb::MappedVectorBinding>>;

impl RelayService {
    pub(super) async fn handle_hybrid_shard(
        &self,
        _request: Request<crate::pb::HybridShardRequest>,
    ) -> Result<Response<crate::pb::HybridShardResponse>, Status> {
        Err(Status::unimplemented(
            "relay: NodeService.HybridShard is not served by a relay coordinator: two-level \
             fusion fuses one list per shard at the root and is partition dependent by \
             design, so a relay standing as one shard would change the answer; use the \
             fused routes (ShardLegs, the cascade) through a relay",
        ))
    }

    pub(super) async fn handle_shard_legs(
        &self,
        request: Request<ShardLegsRequest>,
    ) -> Result<Response<ShardLegsResponse>, Status> {
        crate::metrics::timed(Route::ShardLegs, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let req = request.into_inner();
            super::merge_lexical::refuse_as_of("ShardLegs", req.as_of.as_ref())?;
            let opened = self.open_children(
                "ShardLegs",
                None,
                req.expected_stats_epoch,
                &req.expected_stats_incarnation,
            )?;
            let read_claims = req
                .read_context
                .as_ref()
                .map(|context| {
                    crate::visibility::VisibilityScope::new(context.visibility.as_ref())?;
                    self.child_claims(
                        context.expected_stats_epoch,
                        &context.expected_stats_incarnation,
                        opened.children.len(),
                    )
                })
                .transpose()?;
            if req.k > 0 && !req.vector.is_empty() {
                opened.frozen.ensure_shard_vector_rows().await?;
            }
            let child_nonempty: Vec<bool> = (0..opened.children.len())
                .map(|i| opened.frozen.shard_is_nonempty(i))
                .collect();
            let scope = LegScope::new(&opened.frozen, &req);
            let claims = read_claims.as_deref();
            let shares = shard_legs_shares(&opened, &req, &scope, claims, timeout);
            let unasked = check_unasked_children(&opened, &scope, timeout);
            let (shares, ()) = tokio::try_join!(shares, unasked)?;
            let (mut merged, receipts, binding) =
                merge_leg_shares(&req, &scope, shares, &child_nonempty)?;
            let cut = LegCut::raw(req.k as usize, req.tie_complete);
            bound_legs(&mut merged, cut, LegBudget::MESSAGE)?;
            if let Some(context) = &req.read_context {
                let mut receipt = self.read_receipt(
                    &opened.pinned,
                    opened.children.clone(),
                    context.visibility.as_ref(),
                    read_claims.as_deref(),
                    &receipts,
                )?;
                receipt.vector_binding = binding.flatten();
                merged.read_receipt = Some(receipt);
            }
            self.still_current(&opened.pinned, "ShardLegs")?;
            Ok(Response::new(merged))
        })
        .await
    }
}

/// The request's filters, and the children they rule out.
struct LegScope {
    filters: RequestFilters,
    /// The mask a `StreamSearch` of the same request is opened under: the
    /// two answers' `data_version`s are compared, so they have to ask the
    /// same children. None under a read context, whose receipt is every
    /// child's.
    mask: Option<ShardMask>,
}

impl LegScope {
    fn new(coordinator: &CoordinatorServiceImpl, req: &ShardLegsRequest) -> Self {
        let filters = RequestFilters {
            geo: req.geo_filters.clone(),
            tree: req.filter.clone(),
            ..Default::default()
        };
        let mask = match req.read_context {
            Some(_) => None,
            None => coordinator.vector_scan_mask(filters.tree.as_ref()),
        };
        Self { filters, mask }
    }
}

/// Refuse the parent's claim when a child `scope` rules out answers that it
/// changed since: it gives no legs, but its share is in the statistics of every
/// score. The counts of one that cannot be reached stay in use, so the parent
/// does not lose this relay over a child whose rows it does not want.
async fn check_unasked_children(
    opened: &Opened,
    scope: &LegScope,
    timeout: Option<std::time::Duration>,
) -> Result<(), Status> {
    let unasked = |shard: usize| {
        let ruled_out = scope.mask.as_ref().is_some_and(|mask| mask.skipped[shard]);
        ruled_out && opened.claims[shard] != StatsClaim::default()
    };
    let version = TermStatsRequest {
        version_only: true,
        ..Default::default()
    };
    let requests = (0..opened.children.len())
        .map(|shard| unasked(shard).then(|| version.clone()))
        .collect();
    // A silent child has to be given up before the parent gives up this relay.
    // A parent that does not say how long it waits has the same shard timeout.
    let wait = timeout.unwrap_or_else(|| opened.frozen.fanout_timeout()) / 2;
    let versions = fan_out(
        &opened.frozen,
        &opened.children,
        requests,
        timeout,
        "version read",
        move |link, request| version_if_reached(link, request, wait),
    );
    for (shard, now) in versions.await? {
        let Some(now) = now else { continue };
        let now = StatsClaim::required(now.stats_epoch, &now.stats_incarnation)?;
        if now != opened.claims[shard] {
            return Err(stale_stats_epoch_status(format!(
                "relay: child {shard}, which the filter rules out, changed since its statistics \
                 were read; refetch TermStats"
            )));
        }
    }
    Ok(())
}

/// A child's version; none when it is away, or silent for all of `wait`.
async fn version_if_reached(
    mut link: crate::link::NodeLink,
    request: Request<TermStatsRequest>,
    wait: std::time::Duration,
) -> Result<Response<Option<TermStatsResponse>>, Status> {
    let Ok(read) = tokio::time::timeout(wait, link.term_stats(request)).await else {
        return Ok(Response::new(None));
    };
    match read {
        Err(error) if may_degrade(shard_reason(&error)) => Ok(Response::new(None)),
        read => read.map(|version| version.map(Some)),
    }
}

/// The legs of every child `scope` keeps, each with its index, and each
/// request carrying the child's stats claim and, under a read context, its
/// read claim.
async fn shard_legs_shares(
    opened: &Opened,
    req: &ShardLegsRequest,
    scope: &LegScope,
    read_claims: Option<&[StatsClaim]>,
    timeout: Option<std::time::Duration>,
) -> Result<Vec<(usize, ShardLegsResponse)>, Status> {
    let requests = opened
        .claims
        .iter()
        .enumerate()
        .map(|(shard, claim)| {
            let mask = scope.mask.as_ref();
            if mask.is_some_and(|mask| mask.skipped[shard]) {
                return None;
            }
            let mut child = req.clone();
            child.filter = CoordinatorServiceImpl::shard_filter_tree(&scope.filters, mask, shard);
            child.expected_stats_epoch = claim.epoch;
            child.expected_stats_incarnation = claim.incarnation();
            if let (Some(context), Some(read)) = (&mut child.read_context, read_claims) {
                context.expected_stats_epoch = read[shard].epoch;
                context.expected_stats_incarnation = read[shard].incarnation();
            }
            Some(child)
        })
        .collect();
    fan_out(
        &opened.frozen,
        &opened.children,
        requests,
        timeout,
        "shard legs",
        |mut link, request| async move { link.shard_legs(request).await },
    )
    .await
}

/// End each merged leg where a shard would, and refuse an answer of more
/// than `max_bytes` by the name of the leg that passes it: however many
/// children there are, the parent gets no more than from one shard.
fn bound_legs(merged: &mut ShardLegsResponse, cut: LegCut, max_bytes: usize) -> Result<(), Status> {
    let mut budget = LegBudget::new(cut.k, max_bytes);
    for (leg, rows) in [
        ("vector", &mut merged.vector_hits),
        ("lexical", &mut merged.bm25_hits),
    ] {
        cut.apply(leg, rows, |row| (row.doc_id, row.score))?;
        for row in rows {
            budget.row(leg, row.rerank_candidate.as_ref())?;
        }
    }
    Ok(())
}

/// Raw per-leg lists: the parent merges them by score across its shards,
/// and the union of the children's lists holds the subtree's top of each
/// leg, with every tie at its end when the parent asked for those. The
/// parent orders equal scores by doc id. Under a read context every child must answer a receipt
/// bound to the same vector field; without one, none may.
fn merge_leg_shares(
    req: &ShardLegsRequest,
    scope: &LegScope,
    shares: Vec<(usize, ShardLegsResponse)>,
    child_nonempty: &[bool],
) -> Result<
    (
        ShardLegsResponse,
        Vec<crate::pb::VectorReadReceipt>,
        Binding,
    ),
    Status,
> {
    let mut merged = ShardLegsResponse::default();
    let mut known = KnownFlags::new(&scope.filters, scope.mask.as_ref());
    let mut receipts = Vec::with_capacity(shares.len());
    let mut binding = None;
    let runs_vector = req.k > 0 && !req.vector.is_empty();
    let mut missing_parts = false;
    let mut versions = RowsVersions::default();
    for (shard, share) in shares {
        match (&req.read_context, share.read_receipt.as_ref()) {
            (Some(_), Some(receipt)) => {
                let bound = receipt.vector_binding.as_ref();
                crate::vector_read::check_binding(&req.vector_field, bound, &mut binding)?;
                receipts.push(receipt.clone());
            }
            (None, None) => {}
            _ => {
                return Err(Status::failed_precondition(
                    "relay: hybrid leg read receipt mismatch",
                ))
            }
        }
        known.merge(
            shard,
            scope.mask.as_ref(),
            &share.geo_columns_known,
            &share.filter_columns_known,
        )?;
        if runs_vector {
            let nonempty = child_nonempty[shard]
                || !share.vector_hits.is_empty()
                || share
                    .vector_scan
                    .as_ref()
                    .is_some_and(|s| s.candidates_collected > 0 || s.chunk_calls > 0);
            if nonempty && share.vector_scan.as_ref().map_or(0, |s| s.parts_total) == 0 {
                missing_parts = true;
            }
        }
        versions.answer(shard, share.data_version);
        if let Some(scan) = share.vector_scan {
            check_child_part_stats(&scan, shard, false)?;
            add_scan_stats(
                merged.vector_scan.get_or_insert_with(Default::default),
                scan,
                shard,
            )?;
        }
        merged.vector_hits.extend(share.vector_hits);
        merged.bm25_hits.extend(share.bm25_hits);
    }
    if missing_parts {
        if let Some(scan) = merged.vector_scan.as_mut() {
            clear_part_counts(scan);
        }
    }
    merged.geo_columns_known = known.geo;
    merged.filter_columns_known = known.tree;
    merged.data_version = versions.combined(&[]);
    Ok((merged, receipts, binding))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb::{RawLegHit, RerankCandidatePayload};

    /// Two children's rows, one child after the other: ids 5 and 6 tie 1.
    fn merged() -> ShardLegsResponse {
        let row = |(doc_id, score)| RawLegHit {
            doc_id,
            score,
            rerank_candidate: Some(RerankCandidatePayload {
                text: "a".repeat(50),
                ..Default::default()
            }),
        };
        let rows: Vec<_> = [(5, 2.0), (6, 2.0), (1, 2.0), (2, 1.0)].map(row).into();
        ShardLegsResponse {
            vector_hits: rows[..1].to_vec(),
            bm25_hits: rows,
            ..Default::default()
        }
    }

    #[test]
    fn a_relay_ends_its_legs_where_one_shard_would() {
        let lexical = |max_ties| {
            let mut answer = merged();
            bound_legs(&mut answer, LegCut { k: 1, max_ties }, 1_000)?;
            assert_eq!(answer.vector_hits.len(), 1);
            let ids = answer.bm25_hits.iter().map(|row| row.doc_id);
            Ok::<_, Status>(ids.collect::<Vec<_>>())
        };
        assert_eq!(lexical(None).unwrap(), [1]);
        assert_eq!(lexical(Some(2)).unwrap(), [1, 5, 6]);
        let refused = lexical(Some(1)).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        assert!(refused.message().contains("lexical leg"), "{refused}");
    }

    #[test]
    fn a_relay_refuses_an_answer_too_large_to_send_by_the_name_of_the_leg() {
        let cut = LegCut::raw(4, true);
        bound_legs(&mut merged(), cut, 500).unwrap();
        let refused = bound_legs(&mut merged(), cut, 200).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        assert!(refused.message().contains("lexical leg"), "{refused}");
        let refused = bound_legs(&mut merged(), cut, 50).unwrap_err();
        assert!(refused.message().contains("vector leg"), "{refused}");
    }
}
