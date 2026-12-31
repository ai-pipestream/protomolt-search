//! Composed value routes: documents, stored values, aggregates, and browse pages.

use tonic::{Request, Response, Status};

use crate::metrics::Route;
use crate::pb::QueryStage;

use super::fanout::{fan_out, fan_out_claimed, in_caller_order, read_metadata};
use super::first_reads::{ask_children, tell_parent, Terms};
use super::merge_browse::merge_browse_pages;
use super::merge_util::{add_count, route_ids};
use super::merge_values::merge_aggregate_shares;
use super::{grpc_timeout, RelayService};

/// Write a child's claim into a request that carries one at the top.
macro_rules! set_claim {
    () => {
        |child, claim: &$crate::stats_identity::StatsClaim| {
            child.expected_stats_epoch = claim.epoch;
            child.expected_stats_incarnation = claim.incarnation();
        }
    };
}
pub(super) use set_claim;

impl RelayService {
    pub(super) async fn handle_get_documents(
        &self,
        request: Request<crate::pb::GetDocumentsRequest>,
    ) -> Result<Response<crate::pb::GetDocumentsResponse>, Status> {
        crate::metrics::timed(Route::GetDocuments, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let req = request.into_inner();
            super::merge_lexical::refuse_as_of("GetDocuments", req.as_of.as_ref())?;
            let opened = self.open_children(
                "GetDocuments",
                req.visibility.as_ref(),
                req.expected_stats_epoch,
                &req.expected_stats_incarnation,
            )?;
            let ranges = self
                .ranges_of(&opened.frozen, &opened.children, timeout)
                .await?;
            // The children may be listed in any order.
            let slot_offset = ranges.iter().map(|&(offset, _)| offset).min();
            let slot_offset = slot_offset.unwrap_or(0);
            let mut document_slots = 0u64;
            for (shard, &(_, span)) in ranges.iter().enumerate() {
                add_count(&mut document_slots, span, shard, "document slot")?;
            }
            let requests = route_ids(&ranges, &req.doc_ids)?
                .into_iter()
                .zip(&opened.claims)
                .map(|(doc_ids, claim)| {
                    Some(crate::pb::GetDocumentsRequest {
                        doc_ids,
                        visibility: req.visibility.clone(),
                        expected_stats_epoch: claim.epoch,
                        expected_stats_incarnation: claim.incarnation(),
                        as_of: None,
                    })
                })
                .collect();
            let shares = fan_out(
                &opened.frozen,
                &opened.children,
                requests,
                timeout,
                "get documents",
                |mut link, request| async move { link.get_documents(request).await },
            )
            .await?;
            let mut receipts = Vec::with_capacity(shares.len());
            let mut documents = Vec::new();
            for (_, share) in shares {
                receipts.push(read_metadata(&share));
                documents.extend(share.documents);
            }
            let documents = in_caller_order(&req.doc_ids, documents, |d| d.doc_id);
            let receipt = self.opened_receipt(&opened, req.visibility.as_ref(), &receipts)?;
            Ok(Response::new(crate::pb::GetDocumentsResponse {
                documents,
                stats_epoch: receipt.stats_epoch,
                stats_incarnation: receipt.stats_incarnation,
                visibility_fingerprint: receipt.visibility_fingerprint,
                visibility_columns_known: receipt.visibility_columns_known,
                slot_offset,
                document_slots,
            }))
        })
        .await
    }

    pub(super) async fn handle_resolve_parents(
        &self,
        request: Request<crate::pb::ResolveParentsRequest>,
    ) -> Result<Response<crate::pb::ResolveParentsResponse>, Status> {
        crate::metrics::timed(Route::ResolveParents, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let req = request.into_inner();
            super::merge_lexical::refuse_as_of("ResolveParents", req.as_of.as_ref())?;
            let opened = self.open_children_without(
                "ResolveParents",
                req.visibility.as_ref(),
                (req.expected_stats_epoch, &req.expected_stats_incarnation),
                &req.left_out,
            )?;
            // Ids routed by slot range; every child asked answers, an empty
            // list included, since the receipt needs each one's version.
            let by_child = self.route_opened(&opened, &req.doc_ids, timeout).await?;
            let requests = opened.requests(by_child, |doc_ids, claim| {
                crate::pb::ResolveParentsRequest {
                    doc_ids,
                    visibility: req.visibility.clone(),
                    expected_stats_epoch: claim.epoch,
                    expected_stats_incarnation: claim.incarnation(),
                    fields: req.fields.clone(),
                    left_out: req.left_out.clone(),
                    as_of: None,
                }
            });
            let shares = fan_out(
                &opened.frozen,
                &opened.children,
                requests,
                timeout,
                "resolve parents",
                |mut link, request| async move { link.resolve_parents(request).await },
            )
            .await?;
            let mut receipts = Vec::with_capacity(shares.len());
            let mut parents = Vec::new();
            for (shard, share) in shares {
                if share.fields != req.fields {
                    return Err(Status::failed_precondition(format!(
                        "relay: child {shard} answered lineage fields {:?} for a request \
                         naming {:?}",
                        share.fields, req.fields
                    )));
                }
                receipts.push(read_metadata(&share));
                parents.extend(share.parents);
            }
            let parents = in_caller_order(&req.doc_ids, parents, |p| p.doc_id);
            let receipt = self.opened_receipt(&opened, req.visibility.as_ref(), &receipts)?;
            Ok(Response::new(crate::pb::ResolveParentsResponse {
                parents,
                stats_epoch: receipt.stats_epoch,
                stats_incarnation: receipt.stats_incarnation,
                visibility_fingerprint: receipt.visibility_fingerprint,
                visibility_columns_known: receipt.visibility_columns_known,
                fields: req.fields,
            }))
        })
        .await
    }

    pub(super) async fn handle_aggregate_shard(
        &self,
        request: Request<crate::pb::AggregateShardRequest>,
    ) -> Result<Response<crate::pb::AggregateShardResponse>, Status> {
        crate::metrics::timed(Route::AggregateShard, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let req = request.into_inner();
            super::merge_lexical::refuse_as_of("AggregateShard", req.as_of.as_ref())?;
            let opened = self.open_children(
                "AggregateShard",
                req.visibility.as_ref(),
                req.expected_stats_epoch,
                &req.expected_stats_incarnation,
            )?;
            // Every child folds the request as sent; an id list names
            // rows a child may not serve, which it leaves out as a node
            // leaves out an id outside its range.
            let shares: Vec<crate::pb::AggregateShardResponse> = fan_out_claimed(
                &opened,
                &req,
                set_claim!(),
                timeout,
                "aggregate",
                |mut link, request| async move { link.aggregate_shard(request).await },
            )
            .await?;
            let mut merged = merge_aggregate_shares(
                &req.aggregations,
                &req.group_by,
                req.max_groups,
                &req.histograms,
                &req.percentiles,
                &shares,
            )?;
            let receipt = self.opened_receipt(&opened, req.visibility.as_ref(), &shares)?;
            merged.stats_epoch = receipt.stats_epoch;
            merged.stats_incarnation = receipt.stats_incarnation;
            merged.visibility_fingerprint = receipt.visibility_fingerprint;
            merged.visibility_columns_known = receipt.visibility_columns_known;
            Ok(Response::new(merged))
        })
        .await
    }

    pub(super) async fn handle_quantile_counts(
        &self,
        request: Request<crate::pb::QuantileCountsRequest>,
    ) -> Result<Response<crate::pb::QuantileCountsResponse>, Status> {
        crate::metrics::timed(Route::QuantileCounts, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let req = request.into_inner();
            super::merge_lexical::refuse_as_of("QuantileCounts", req.as_of.as_ref())?;
            let opened = self.open_children(
                "QuantileCounts",
                req.visibility.as_ref(),
                req.expected_stats_epoch,
                &req.expected_stats_incarnation,
            )?;
            // A Boolean round carries the plan's own claim, translated
            // per child as the plan route translates it.
            let plan_claims = match req.boolean.as_ref() {
                Some(plan) => Some(self.child_claims(
                    (plan.expected_stats_epoch, &plan.expected_stats_incarnation),
                    &opened.children,
                    &[],
                )?),
                None => None,
            };
            let requests = opened
                .claims
                .iter()
                .enumerate()
                .map(|(shard, claim)| {
                    let mut child_req = req.clone();
                    child_req.expected_stats_epoch = claim.epoch;
                    child_req.expected_stats_incarnation = claim.incarnation();
                    if let (Some(plan), Some(plan_claims)) =
                        (child_req.boolean.as_mut(), plan_claims.as_ref())
                    {
                        plan.expected_stats_epoch = plan_claims[shard].epoch;
                        plan.expected_stats_incarnation = plan_claims[shard].incarnation();
                    }
                    Some(child_req)
                })
                .collect();
            let shares = super::fanout::shares_only(
                fan_out(
                    &opened.frozen,
                    &opened.children,
                    requests,
                    timeout,
                    "quantile counts",
                    |mut link, request| async move { link.quantile_counts(request).await },
                )
                .await?,
            );
            let counts = sum_quantile_counts(req.targets.len(), &shares)?;
            let receipt = self.opened_receipt(&opened, req.visibility.as_ref(), &shares)?;
            Ok(Response::new(crate::pb::QuantileCountsResponse {
                counts,
                stats_epoch: receipt.stats_epoch,
                stats_incarnation: receipt.stats_incarnation,
                visibility_fingerprint: receipt.visibility_fingerprint,
                visibility_columns_known: receipt.visibility_columns_known,
            }))
        })
        .await
    }

    pub(super) async fn handle_browse_shard(
        &self,
        request: Request<crate::pb::BrowseShardRequest>,
    ) -> Result<Response<crate::pb::BrowseShardResponse>, Status> {
        crate::metrics::timed(Route::BrowseShard, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let req = request.into_inner();
            if req.k == 0 {
                return Err(Status::invalid_argument("browse requires k > 0"));
            }
            for sort in &req.sort {
                crate::sortkeys::target_field(&sort.column)?;
            }
            super::merge_lexical::refuse_as_of("BrowseShard", req.as_of.as_ref())?;
            let mut opened = self.open_children_without(
                "BrowseShard",
                req.visibility.as_ref(),
                (req.expected_stats_epoch, &req.expected_stats_incarnation),
                &req.left_out,
            )?;
            let terms = Terms {
                // A child that is lost here keeps the version the parent holds of it.
                allow_partial: req.allow_partial_results && req.expected_stats_epoch != 0,
                caller_timeout_ms: req.caller_timeout_ms,
                timeout,
                left_out: &req.left_out,
            };
            let relaying = terms.applied_to(opened.frozen.clone());
            // The boundary is a row's keys and id, which each child
            // applies to its rows as sent.
            let requests = opened.requests(std::iter::repeat(()), |(), claim| {
                crate::pb::BrowseShardRequest {
                    expected_stats_epoch: claim.epoch,
                    expected_stats_incarnation: claim.incarnation(),
                    allow_partial_results: terms.allow_partial,
                    caller_timeout_ms: Some(relaying.fanout_timeout_ms()),
                    ..req.clone()
                }
            });
            let answered = ask_children(
                &relaying,
                requests,
                "browse",
                QueryStage::Browse,
                |mut link, request| async move { link.browse_shard(request).await },
            )
            .await?;
            opened.left_out.fill(true);
            for (child, _) in &answered {
                opened.left_out[*child] = false;
            }
            let shares = super::fanout::shares_only(answered);
            let mut merged = merge_browse_pages(&req, &shares)?;
            let receipt = self.opened_receipt(&opened, req.visibility.as_ref(), &shares)?;
            tell_parent(&relaying, &mut merged, terms.allow_partial)?;
            merged.stats_epoch = receipt.stats_epoch;
            merged.stats_incarnation = receipt.stats_incarnation;
            merged.visibility_fingerprint = receipt.visibility_fingerprint;
            merged.visibility_columns_known = receipt.visibility_columns_known;
            Ok(Response::new(merged))
        })
        .await
    }
}

/// The per-target counts summed across children, each child sized as
/// the request's targets.
fn sum_quantile_counts(
    targets: usize,
    shares: &[crate::pb::QuantileCountsResponse],
) -> Result<Vec<u64>, Status> {
    let mut counts = vec![0u64; targets];
    for (shard, share) in shares.iter().enumerate() {
        if share.counts.len() != counts.len() {
            return Err(Status::internal(format!(
                "relay: child {shard} answered {} quantile counts for {} targets",
                share.counts.len(),
                counts.len()
            )));
        }
        for (total, &count) in counts.iter_mut().zip(&share.counts) {
            add_count(total, count, shard, "quantile count")?;
        }
    }
    Ok(counts)
}
