//! Which floor pruning mode a vector search runs under, and the modes a
//! scan refuses.

use super::filters::RequestFilters;
use crate::pb::{FloorPruneMode, FloorPruneModeChoice, SearchRequest};
use crate::vector::FloorPruneSpec;
use tonic::Status;

/// Whether a request turns floor pruning on: by name, or by a pruning
/// control with `floor_prune` absent.
pub(super) fn prunes(req: &SearchRequest) -> bool {
    let (on, greediness) = (req.floor_prune, req.floor_greediness_ppm);
    FloorPruneSpec::asked(on, greediness, req.floor_clamp_min)
}

/// The mode a pruning request runs under, and why. One that names none
/// runs SEEDED_CAP, or LOCAL_ONLY where a seeded cap cannot run.
pub(super) fn choose_floor_mode(
    req: &SearchRequest,
    filters: &mut RequestFilters,
    exact_fp32_scan: bool,
) -> FloorPruneModeChoice {
    if !prunes(req) {
        return FloorPruneModeChoice::Unspecified;
    }
    if filters.floor_prune_mode != FloorPruneMode::Unspecified {
        return FloorPruneModeChoice::Named;
    }
    let (mode, choice) = if req.collapse_parents {
        (
            FloorPruneMode::LocalOnly,
            FloorPruneModeChoice::LocalForCollapse,
        )
    } else if exact_fp32_scan {
        (
            FloorPruneMode::LocalOnly,
            FloorPruneModeChoice::LocalForExactScan,
        )
    } else {
        (FloorPruneMode::SeededCap, FloorPruneModeChoice::Default)
    };
    filters.floor_prune = Some(true);
    filters.floor_prune_mode = mode;
    choice
}

/// Refuse a floor mode where the scan does not prune, or does not carry
/// what the request asks for.
pub(super) fn check_floor_mode(
    filters: &RequestFilters,
    exact_fp32_scan: bool,
) -> Result<(), Status> {
    if exact_fp32_scan && filters.measures_cap() {
        let name = match filters.floor_prune_mode {
            FloorPruneMode::BoundedShared => "BOUNDED_SHARED",
            _ => "SEEDED_CAP",
        };
        return Err(Status::invalid_argument(format!(
            "floor_prune_mode {name} prunes a walk and cannot be combined with an exact fp32 scan"
        )));
    }
    if filters.seed_depth_percent.is_some() && !filters.measures_cap() {
        return Err(Status::invalid_argument(
            "seed_depth_percent requires floor pruning under SEEDED_CAP or BOUNDED_SHARED, \
             and this search prunes LOCAL_ONLY",
        ));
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
pub(super) fn floor_mode_run(asked: FloorPruneMode, cap_dropped: bool) -> FloorPruneMode {
    match asked {
        FloorPruneMode::BoundedShared => FloorPruneMode::BoundedShared,
        FloorPruneMode::SeededCap if !cap_dropped => FloorPruneMode::SeededCap,
        _ => FloorPruneMode::LocalOnly,
    }
}

#[cfg(test)]
#[path = "floor_mode_tests.rs"]
mod tests;
