//! Document-mode expansion below a relay: every child lists its admitted
//! rows of the requested parents, and the relay answers as one shard.

use tonic::{Request, Response, Status};

use crate::coordinator::{ExpandMerge, RequestFilters};
use crate::metrics::Route;
use crate::pb::{ExpandParentsRequest, ExpandParentsResponse};

use super::fanout::{claimed_requests, fan_out, read_metadata};
use super::health::slot_order;
use super::merge_util::KnownFlags;
use super::stream_search::child_error;
use super::values::set_claim;
use super::{grpc_timeout, RelayService};

impl RelayService {
    /// Every child is asked for every parent, except those the request goes
    /// on without: a document's chunks can lie on any of them, and the
    /// receipt needs the version of each.
    pub(super) async fn handle_expand_parents(
        &self,
        request: Request<ExpandParentsRequest>,
    ) -> Result<Response<ExpandParentsResponse>, Status> {
        crate::metrics::timed(Route::ExpandParents, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let req = request.into_inner();
            super::merge_lexical::refuse_as_of("ExpandParents", req.as_of.as_ref())?;
            let opened = self.open_children_without(
                "ExpandParents",
                req.visibility.as_ref(),
                (req.expected_stats_epoch, &req.expected_stats_incarnation),
                &req.left_out,
            )?;
            let shares = fan_out(
                &opened.frozen,
                &opened.children,
                claimed_requests(&req, &opened, set_claim!()),
                timeout,
                "expand parents",
                |mut link, request| async move { link.expand_parents(request).await },
            )
            .await?;
            let mut merged = merge_expansions(&req, &opened.children, &shares)?;
            let receipts: Vec<_> = shares.iter().map(|(_, s)| read_metadata(s)).collect();
            let receipt = self.opened_receipt(&opened, req.visibility.as_ref(), &receipts)?;
            merged.stats_epoch = receipt.stats_epoch;
            merged.stats_incarnation = receipt.stats_incarnation;
            merged.visibility_fingerprint = receipt.visibility_fingerprint;
            merged.visibility_columns_known = receipt.visibility_columns_known;
            Ok(Response::new(merged))
        })
        .await
    }
}

/// The children's replies, each with its child's index and in child order, as
/// one shard's: each checked as the coordinator checks a shard's, counts
/// summed, rows joined, known columns ORed, over the children's one
/// contiguous slot range. A child left out has no reply, and the range then
/// reaches from the first child asked to the last. The receipt fields are
/// the caller's.
pub(super) fn merge_expansions(
    req: &ExpandParentsRequest,
    children: &[String],
    shares: &[(usize, ExpandParentsResponse)],
) -> Result<ExpandParentsResponse, Status> {
    let filters = RequestFilters {
        geo: req.geo_filters.clone(),
        tree: req.filter.clone(),
        ..Default::default()
    };
    let mut known = KnownFlags::new(&filters, None);
    let mut merge = ExpandMerge::new(&req.parent_ids, req.max_rows_per_parent);
    let mut ranges = vec![None; children.len()];
    for (child, share) in shares {
        let child = *child;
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
        ranges[child] = Some((share.slot_offset, share.document_slots));
    }
    let order = slot_order(children, &ranges, !req.left_out.is_empty())?;
    let held = |child: Option<&usize>| child.and_then(|&child| ranges[child]);
    let (Some((start, _)), Some((last, span))) = (held(order.first()), held(order.last())) else {
        return Err(Status::failed_precondition(
            "relay: a relay coordinator has no children",
        ));
    };
    Ok(ExpandParentsResponse {
        parents: merge.into_reply(&req.parent_ids)?,
        filter_columns_known: known.tree,
        geo_columns_known: known.geo,
        slot_offset: start,
        document_slots: last - start + span,
        ..Default::default()
    })
}

#[cfg(test)]
#[path = "expand_parents_tests.rs"]
mod tests;
