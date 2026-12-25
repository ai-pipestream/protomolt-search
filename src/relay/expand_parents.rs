//! Document-mode expansion below a relay: every child lists its admitted
//! rows of the requested parents, and the relay answers as one shard.

use tonic::{Request, Response, Status};

use crate::coordinator::{ExpandMerge, RequestFilters};
use crate::metrics::Route;
use crate::pb::{ExpandParentsRequest, ExpandParentsResponse};

use super::fanout::fan_out_claimed;
use super::health::contiguous_order;
use super::merge_util::KnownFlags;
use super::stream_search::child_error;
use super::values::set_claim;
use super::{grpc_timeout, RelayService};

impl RelayService {
    /// Every child is asked for every parent: a document's chunks can lie
    /// on any of them, and the receipt needs every child's version.
    pub(super) async fn handle_expand_parents(
        &self,
        request: Request<ExpandParentsRequest>,
    ) -> Result<Response<ExpandParentsResponse>, Status> {
        crate::metrics::timed(Route::ExpandParents, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let req = request.into_inner();
            let opened = self.open_children(
                "ExpandParents",
                req.visibility.as_ref(),
                req.expected_stats_epoch,
                &req.expected_stats_incarnation,
            )?;
            let shares = fan_out_claimed(
                &opened,
                &req,
                set_claim!(),
                timeout,
                "expand parents",
                |mut link, request| async move { link.expand_parents(request).await },
            )
            .await?;
            let mut merged = merge_expansions(&req, &opened.children, &shares)?;
            let receipt = self.opened_receipt(&opened, req.visibility.as_ref(), &shares)?;
            merged.stats_epoch = receipt.stats_epoch;
            merged.stats_incarnation = receipt.stats_incarnation;
            merged.visibility_fingerprint = receipt.visibility_fingerprint;
            merged.visibility_columns_known = receipt.visibility_columns_known;
            Ok(Response::new(merged))
        })
        .await
    }
}

/// The children's replies, one per child in child order, as one shard's:
/// each checked as the coordinator checks a shard's, counts summed, rows
/// joined, known columns ORed, over the children's one contiguous slot
/// range. The receipt fields are the caller's.
pub(super) fn merge_expansions(
    req: &ExpandParentsRequest,
    children: &[String],
    shares: &[ExpandParentsResponse],
) -> Result<ExpandParentsResponse, Status> {
    let filters = RequestFilters {
        geo: req.geo_filters.clone(),
        tree: req.filter.clone(),
        ..Default::default()
    };
    let mut known = KnownFlags::new(&filters, None);
    let mut merge = ExpandMerge::new(&req.parent_ids, req.max_rows_per_parent);
    for (child, share) in shares.iter().enumerate() {
        let addr = children.get(child).map_or("", String::as_str);
        merge
            .add(child, share)
            .map_err(|status| child_error(child, addr, "expand parents", status))?;
        known.merge(
            child,
            None,
            &share.geo_columns_known,
            &share.filter_columns_known,
        )?;
    }
    let ranges: Vec<(u64, u64)> = shares
        .iter()
        .map(|share| (share.slot_offset, share.document_slots))
        .collect();
    let order = contiguous_order(children, &ranges)?;
    let (Some(&first), Some(&last)) = (order.first(), order.last()) else {
        return Err(Status::failed_precondition(
            "relay: a relay coordinator has no children",
        ));
    };
    Ok(ExpandParentsResponse {
        parents: merge.into_reply(&req.parent_ids)?,
        filter_columns_known: known.tree,
        geo_columns_known: known.geo,
        slot_offset: ranges[first].0,
        document_slots: ranges[last].0 - ranges[first].0 + ranges[last].1,
        ..Default::default()
    })
}

#[cfg(test)]
#[path = "expand_parents_tests.rs"]
mod tests;
