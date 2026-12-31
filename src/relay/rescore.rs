//! The rescoring routes: each candidate id goes to the child whose slot
//! range holds it, the children score their own, and the relay merges
//! the hits in the order a node answers in with one read receipt.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use tonic::{Request, Response, Status};

use crate::coordinator::CoordinatorServiceImpl;
use crate::metrics::Route;
use crate::pb::{Bm25RescoreRequest, Bm25RescoreResponse, QueryStage};
use crate::placement::ShardMask;

use super::fanout::{fan_out, read_metadata, shares_only, Opened};
use super::first_reads::{ask_wanted_children, tell_parent, Terms};
use super::merge_util::{add_count, by_score_then_id, merge_known};
use super::{grpc_timeout, RelayService};

/// The children opened for a routed route and the candidate ids sorted
/// into the child that owns each. An id in no child's range is another
/// shard's and is dropped, as a node drops an id outside its own range.
struct Routed {
    opened: Opened,
    by_child: Vec<Vec<u64>>,
}

impl RelayService {
    /// Open the children under the parent's claim, read their slot
    /// ranges from their health, and route `ids` by them.
    async fn open_routed(
        &self,
        route: &str,
        visibility: Option<&crate::pb::DocumentVisibility>,
        claim: (u64, &[u8]),
        left_out: &[String],
        timeout: Option<Duration>,
        ids: &[u64],
    ) -> Result<Routed, Status> {
        let opened = self.open_children_without(route, visibility, claim, left_out)?;
        let by_child = self.route_opened(&opened, ids, timeout).await?;
        Ok(Routed { opened, by_child })
    }

    pub(super) async fn handle_vector_rescore(
        &self,
        request: Request<crate::pb::VectorRescoreRequest>,
    ) -> Result<Response<crate::pb::VectorRescoreResponse>, Status> {
        crate::metrics::timed(Route::VectorRescore, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let req = request.into_inner();
            super::merge_lexical::refuse_as_of("VectorRescore", req.as_of.as_ref())?;
            let claim = (
                req.expected_stats_epoch,
                &req.expected_stats_incarnation[..],
            );
            let visibility = req.visibility.as_ref();
            let Routed { opened, by_child } = self
                .open_routed(
                    "VectorRescore",
                    visibility,
                    claim,
                    &req.left_out,
                    timeout,
                    &req.candidate_ids,
                )
                .await?;
            let requests = opened.requests(by_child, |candidate_ids, claim| {
                crate::pb::VectorRescoreRequest {
                    vector: req.vector.clone(),
                    candidate_ids,
                    field: req.field.clone(),
                    embedding_model: req.embedding_model.clone(),
                    visibility: req.visibility.clone(),
                    expected_stats_epoch: claim.epoch,
                    expected_stats_incarnation: claim.incarnation(),
                    left_out: req.left_out.clone(),
                    as_of: None,
                }
            });
            let shares = fan_out(
                &opened.frozen,
                &opened.children,
                requests,
                timeout,
                "vector rescore",
                |mut link, request| async move { link.vector_rescore(request).await },
            )
            .await?;
            let mut receipts = Vec::with_capacity(shares.len());
            let mut binding = None;
            let mut hits = Vec::new();
            for share in shares_only(shares) {
                let bound = share.vector_binding.as_ref();
                crate::vector_read::check_binding(&req.field, bound, &mut binding)?;
                receipts.push(read_metadata(&share));
                hits.extend(share.hits);
            }
            // The order one node answers in, over the union of the children's.
            hits.sort_by(|a, b| by_score_then_id((a.score, a.doc_id), (b.score, b.doc_id)));
            self.still_current(&opened.pinned, "VectorRescore")?;
            let receipt = self.opened_receipt(&opened, visibility, &receipts)?;
            Ok(Response::new(crate::pb::VectorRescoreResponse {
                hits,
                vector_binding: binding.flatten(),
                stats_epoch: receipt.stats_epoch,
                stats_incarnation: receipt.stats_incarnation,
                visibility_fingerprint: receipt.visibility_fingerprint,
                visibility_columns_known: receipt.visibility_columns_known,
            }))
        })
        .await
    }

    pub(super) async fn handle_exact_vector_rescore(
        &self,
        request: Request<crate::pb::ExactVectorRescoreRequest>,
    ) -> Result<Response<crate::pb::ExactVectorRescoreResponse>, Status> {
        crate::metrics::timed(Route::ExactVectorRescore, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let req = request.into_inner();
            super::merge_lexical::refuse_as_of("ExactVectorRescore", req.as_of.as_ref())?;
            // The root sends every candidate to every shard and each
            // shard answers for the ids it owns; only a child that owns
            // some is asked for them.
            let mut requested = req.candidate_ids;
            if requested.is_sorted() {
                requested.dedup();
            } else {
                let mut seen = HashSet::with_capacity(requested.len());
                requested.retain(|id| seen.insert(*id));
            }
            let claim = (
                req.expected_stats_epoch,
                &req.expected_stats_incarnation[..],
            );
            let visibility = req.visibility.as_ref();
            let Routed { opened, by_child } = self
                .open_routed(
                    "ExactVectorRescore",
                    visibility,
                    claim,
                    &req.left_out,
                    timeout,
                    &requested,
                )
                .await?;
            let requests = opened.requests(by_child, |mut candidate_ids, claim| {
                candidate_ids.sort_unstable();
                candidate_ids.dedup();
                crate::pb::ExactVectorRescoreRequest {
                    vector: req.vector.clone(),
                    candidate_ids,
                    field: req.field.clone(),
                    embedding_model: req.embedding_model.clone(),
                    visibility: req.visibility.clone(),
                    expected_stats_epoch: claim.epoch,
                    expected_stats_incarnation: claim.incarnation(),
                    left_out: req.left_out.clone(),
                    as_of: None,
                    max_logical_bytes: req.max_logical_bytes,
                }
            });
            let shares = fan_out(
                &opened.frozen,
                &opened.children,
                requests,
                timeout,
                "exact vector rescore",
                |mut link, request| async move { link.exact_vector_rescore(request).await },
            )
            .await?;
            let (mut merged, receipts, binding) =
                merge_exact_shares(&req.field, &requested, shares)?;
            self.still_current(&opened.pinned, "ExactVectorRescore")?;
            let receipt = self.opened_receipt(&opened, visibility, &receipts)?;
            merged.vector_binding = binding.flatten();
            merged.stats_epoch = receipt.stats_epoch;
            merged.stats_incarnation = receipt.stats_incarnation;
            merged.visibility_fingerprint = receipt.visibility_fingerprint;
            merged.visibility_columns_known = receipt.visibility_columns_known;
            Ok(Response::new(merged))
        })
        .await
    }

    pub(super) async fn handle_bm25_rescore(
        &self,
        request: Request<Bm25RescoreRequest>,
    ) -> Result<Response<Bm25RescoreResponse>, Status> {
        crate::metrics::timed(Route::Bm25Rescore, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let req = request.into_inner();
            super::merge_lexical::refuse_as_of("Bm25Rescore", req.as_of.as_ref())?;
            let claim = (
                req.expected_stats_epoch,
                &req.expected_stats_incarnation[..],
            );
            let visibility = req.visibility.as_ref();
            let mut opened =
                self.open_children_without("Bm25Rescore", visibility, claim, &req.left_out)?;
            opened.frozen = Terms::of_rescoring(&req, timeout).applied_to(opened.frozen);
            let mask = pool_mask(&opened.frozen, &req);
            // A child that is gone doesn't tell its range either.
            opened.goes_without |= req.allow_partial_results || mask.is_some();
            let by_child = self
                .route_opened(&opened, &req.candidate_ids, timeout)
                .await?;
            let requested: Vec<HashSet<u64>> = by_child
                .iter()
                .map(|ids| ids.iter().copied().collect())
                .collect();
            let caller_timeout_ms = Some(opened.frozen.fanout_timeout_ms());
            let requests = opened.requests(by_child, |candidate_ids, claim| {
                let mut child_req = req.clone();
                child_req.caller_timeout_ms = caller_timeout_ms;
                child_req.candidate_ids = candidate_ids;
                child_req.expected_stats_epoch = claim.epoch;
                child_req.expected_stats_incarnation = claim.incarnation();
                child_req
            });
            let patience = req.caller_timeout_ms;
            let patience = patience.map(|ms| Duration::from_millis(ms.into()));
            let unasked = self.check_unasked_children(&opened, mask.as_ref(), timeout, patience);
            let shares = rescored_by_children(&opened.frozen, mask.as_ref(), requests);
            let (shares, ()) = tokio::try_join!(shares, unasked)?;
            let answered: Vec<usize> = shares.iter().map(|(child, _)| *child).collect();
            let (hits, stage_known, receipts) = merge_bm25_rescores(&requested, shares)?;
            self.still_current(&opened.pinned, "Bm25Rescore")?;
            // A child that did not answer stands under the version the parent holds of it.
            let mut of_child = vec![None; opened.children.len()];
            for (child, receipt) in answered.iter().zip(&receipts) {
                of_child[*child] = Some(receipt);
            }
            let receipt = self.receipt_over(
                &opened.pinned,
                opened.children.clone(),
                visibility,
                Some(&opened.claims),
                &of_child,
            )?;
            let mut merged = Bm25RescoreResponse {
                stats_epoch: receipt.stats_epoch,
                stats_incarnation: receipt.stats_incarnation,
                visibility_fingerprint: receipt.visibility_fingerprint,
                visibility_columns_known: receipt.visibility_columns_known,
                hits,
                stage_columns_known: stage_known
                    .unwrap_or_else(|| vec![false; req.score_stages.len()]),
                ..Default::default()
            };
            tell_parent(&opened.frozen, &mut merged, req.allow_partial_results)?;
            Ok(Response::new(merged))
        })
        .await
    }
}

/// The children that the filter of a cascade's pool rules out. Under a document
/// scope, or with score stages, every child has to answer for itself.
fn pool_mask(frozen: &CoordinatorServiceImpl, req: &Bm25RescoreRequest) -> Option<ShardMask> {
    let every_child = req.visibility.is_some() || !req.score_stages.is_empty();
    let mask = (!every_child).then(|| frozen.vector_scan_mask(req.filter.as_ref()));
    mask.flatten()
}

/// The scores of every child that `mask` keeps, each with its index.
async fn rescored_by_children(
    frozen: &CoordinatorServiceImpl,
    mask: Option<&ShardMask>,
    mut requests: Vec<Option<Bm25RescoreRequest>>,
) -> Result<Vec<(usize, Bm25RescoreResponse)>, Status> {
    for (child, request) in requests.iter_mut().enumerate() {
        if mask.is_some_and(|mask| mask.skipped[child]) {
            *request = None;
        }
    }
    let route = ("bm25 rescore", QueryStage::Hybrid);
    ask_wanted_children(
        frozen,
        mask,
        requests,
        route,
        |mut link, request| async move { link.bm25_rescore(request).await },
    )
    .await
}

type ExactMerge = (
    crate::pb::ExactVectorRescoreResponse,
    Vec<crate::pb::VectorReadReceipt>,
    Option<Option<crate::pb::MappedVectorBinding>>,
);

/// The exact rescores as one: byte and page counts summed with a check,
/// one row per owned id in request order, an id two children answer a
/// sign the slot ranges overlap.
fn merge_exact_shares(
    field: &str,
    requested: &[u64],
    shares: Vec<(usize, crate::pb::ExactVectorRescoreResponse)>,
) -> Result<ExactMerge, Status> {
    let mut receipts = Vec::with_capacity(shares.len());
    let mut binding = None;
    let mut merged = crate::pb::ExactVectorRescoreResponse::default();
    let mut by_id = HashMap::new();
    for (i, share) in shares {
        crate::vector_read::check_binding(field, share.vector_binding.as_ref(), &mut binding)?;
        receipts.push(read_metadata(&share));
        add_count(
            &mut merged.logical_bytes,
            share.logical_bytes,
            i,
            "logical bytes",
        )?;
        add_count(
            &mut merged.pages_touched,
            share.pages_touched,
            i,
            "page count",
        )?;
        merged.tasks = merged.tasks.saturating_add(share.tasks);
        for hit in share.hits {
            if by_id.insert(hit.doc_id, hit).is_some() {
                return Err(Status::failed_precondition(
                    "relay: exact vector rescore candidate answered by more than one \
                     child; slot ranges overlap",
                ));
            }
        }
    }
    merged.hits = requested.iter().filter_map(|id| by_id.remove(id)).collect();
    Ok((merged, receipts, binding))
}

type Bm25RescoreMerge = (
    Vec<crate::pb::Bm25Hit>,
    Option<Vec<bool>>,
    Vec<crate::pb::VectorReadReceipt>,
);

/// The BM25 rescores as one: every hit one the child was asked for,
/// once, with a finite score; the stage flags ORed; ids ascending.
fn merge_bm25_rescores(
    requested: &[HashSet<u64>],
    shares: Vec<(usize, Bm25RescoreResponse)>,
) -> Result<Bm25RescoreMerge, Status> {
    let mut hits = Vec::new();
    let mut stage_known: Option<Vec<bool>> = None;
    let mut receipts = Vec::with_capacity(shares.len());
    for (i, share) in shares {
        merge_known(
            "stage-column",
            i,
            &mut stage_known,
            &share.stage_columns_known,
        )?;
        let mut seen = HashSet::new();
        for hit in &share.hits {
            if !requested[i].contains(&hit.doc_id)
                || !hit.score.is_finite()
                || !seen.insert(hit.doc_id)
            {
                return Err(Status::failed_precondition(
                    "relay: BM25 child returned an unrequested, duplicate or nonfinite score",
                ));
            }
        }
        receipts.push(read_metadata(&share));
        hits.extend(share.hits);
    }
    hits.sort_by_key(|hit| hit.doc_id);
    Ok((hits, stage_known, receipts))
}
