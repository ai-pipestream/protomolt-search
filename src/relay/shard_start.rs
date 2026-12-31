//! The first frame of a relayed `SearchShard`: its validation, and the
//! filters and dense controls it carries to every child.

use tonic::{Status, Streaming};

use super::merge_lexical::refuse_as_of;
use crate::coordinator::RequestFilters;
use crate::pb::{search_shard_request, SearchShardRequest};
use crate::read_to_end::ReadToEnd;

/// The first frame of a `SearchShard`, validated: it must be the start,
/// carry no scoped read context, and name valid filters.
pub(super) async fn read_start(
    inbound: &mut ReadToEnd<Streaming<SearchShardRequest>>,
) -> Result<crate::pb::StartShardSearch, Status> {
    let start = match inbound.message().await? {
        Some(SearchShardRequest {
            payload: Some(search_shard_request::Payload::Start(start)),
        }) => start,
        _ => {
            return Err(Status::invalid_argument(
                "first SearchShardRequest must be StartShardSearch",
            ))
        }
    };
    if start.read_context.is_some() {
        return Err(Status::failed_precondition(
            "relay: scoped vector scans require child read receipt composition",
        ));
    }
    refuse_as_of("SearchShard", start.as_of.as_ref())?;
    if let Some(msg) = crate::node::collapse_conflict(&start) {
        return Err(Status::invalid_argument(msg));
    }
    crate::node::validate_geo_filters(&start.geo_filters)?;
    if let Some(f) = start.filter.as_ref() {
        crate::filter::validate_filter(f)?;
    }
    Ok(start)
}

pub(super) fn shard_filters(start: &crate::pb::StartShardSearch) -> RequestFilters {
    RequestFilters {
        geo: start.geo_filters.clone(),
        tree: start.filter.clone(),
        enumerate_max_rows: start.enumerate_max_rows,
        filter_strategy: start.filter_strategy,
        enumerate_all: start.enumerate_all,
        staged_selection: start.staged_selection,
        patience_saturation_ppm: start.patience_saturation_ppm,
        patience_hops: start.patience_hops,
        floor_prune: start.floor_prune,
        floor_k: start.floor_k.or(Some(start.k)),
        parent_floor_share_ppm: start.floor_share_ppm,
        floor_greediness_ppm: start.floor_greediness_ppm,
        floor_clamp_min: start.floor_clamp_min,
        share_first_lambda: None,
        share_first_spare: None,
        shard_beam_multiple: None,
        widen_alone: false,
        floor_prune_mode: crate::pb::FloorPruneMode::Unspecified,
        seed_depth_percent: None,
        prune_floor: start.prune_floor,
        first_depth: None,
        rows_since: super::rows_versions::by_child(&start.rows_since),
        max_opportunistic_hops: start.max_opportunistic_hops,
        include_rerank_candidate: start.include_rerank_candidate,
        exact_fp32_scan: start.exact_fp32_scan,
    }
}
