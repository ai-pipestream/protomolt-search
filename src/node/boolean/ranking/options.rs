//! Validation of the vector search options a request may carry.

use super::*;

/// An enumerate threshold names a filter regime, so only a provider that
/// has one may be handed it: anything else would serve the request under a
/// rule its policy point was not measured with.
pub(in crate::node) fn check_enumerate_threshold(
    index: &VectorIndex,
    rows: Option<u32>,
) -> Result<(), Status> {
    let Some(rows) = rows else {
        return Ok(());
    };
    let descriptor = index.descriptor();
    if descriptor
        .capabilities
        .contains(&crate::vector::VectorCapability::MaskEnumeration)
    {
        return Ok(());
    }
    Err(Status::failed_precondition(format!(
        "vector backend {:?} has no enumerate regime for the request's threshold of {rows} \
         rows (it does not advertise mask_enumeration)",
        descriptor.backend_kind
    )))
}

/// The plan's selection controls. Whole-set enumeration on a provider
/// without an enumerate regime is refused: its own scan already scores
/// every row, and only a regime provider can be pinned to.
pub(in crate::node) fn selection_controls(
    index: &VectorIndex,
    strategy: i32,
    enumerate_all: bool,
    staged: bool,
) -> Result<crate::vector::SelectionControls, Status> {
    use crate::pb::DenseFilterStrategy as Strategy;
    let filter_routing = match Strategy::try_from(strategy) {
        Ok(Strategy::Default | Strategy::Speed) => crate::vector::FilterRouting::Speed,
        Ok(Strategy::EnumerateSmall) => crate::vector::FilterRouting::Exact,
        Err(_) => {
            return Err(Status::invalid_argument(format!(
                "unknown dense filter_strategy {strategy}"
            )))
        }
    };
    if enumerate_all
        && !index
            .descriptor()
            .capabilities
            .contains(&crate::vector::VectorCapability::MaskEnumeration)
    {
        return Err(Status::failed_precondition(format!(
            "vector backend {:?} cannot pin enumeration of every admitted row (it does \
             not advertise mask_enumeration)",
            index.descriptor().backend_kind
        )));
    }
    let capabilities = index.descriptor().capabilities;
    if staged && !capabilities.contains(&crate::vector::VectorCapability::StagedTopK) {
        return Err(Status::failed_precondition(format!(
            "vector backend {:?} cannot select by staged top-k on this generation (it does \
             not advertise staged_top_k)",
            index.descriptor().backend_kind
        )));
    }
    Ok(crate::vector::SelectionControls {
        filter_routing,
        enumerate_all,
        staged,
        beam: None,
    })
}

pub(in crate::node) fn check_patience_options(
    index: &VectorIndex,
    saturation_ppm: Option<u32>,
    hops: Option<u32>,
) -> Result<Option<crate::vector::PatienceSpec>, Status> {
    let (ppm, hops) = match (saturation_ppm, hops) {
        (None, None) => return Ok(None),
        (Some(ppm), Some(hops)) => (ppm, hops),
        _ => {
            return Err(Status::invalid_argument(
                "patience_saturation_ppm and patience_hops must be set together",
            ));
        }
    };
    let descriptor = index.descriptor();
    if !descriptor
        .capabilities
        .contains(&crate::vector::VectorCapability::PatienceEarlyStop)
    {
        return Err(Status::failed_precondition(format!(
            "vector backend {:?} does not support patience early stopping (it does not advertise \
             patience_early_stop)",
            descriptor.backend_kind
        )));
    }
    if !(1..=1_000_000).contains(&ppm) {
        return Err(Status::invalid_argument(format!(
            "patience_saturation_ppm {ppm} must be in 1..=1000000"
        )));
    }
    if hops == 0 {
        return Err(Status::invalid_argument(
            "patience_hops must be positive when patience_saturation_ppm is set",
        ));
    }
    Ok(Some(crate::vector::PatienceSpec::from_ppm(ppm, hops)))
}

/// Validate a start's `prune_floor`: it steers a pruning walk, so it needs
/// `floor_prune = true`; it is a row-level floor, so a parent-collapsing or
/// exact FP32 scan, which keeps no such floor, refuses it; and it must be a
/// finite score.
pub(in crate::node) fn check_prune_floor(
    prune_floor: Option<f32>,
    floor_prune: Option<bool>,
    (collapse_parents, exact_fp32_scan): (bool, bool),
) -> Result<Option<f32>, Status> {
    let Some(floor) = prune_floor else {
        return Ok(None);
    };
    if floor_prune != Some(true) {
        return Err(Status::invalid_argument(
            "prune_floor requires floor_prune = true",
        ));
    }
    if collapse_parents || exact_fp32_scan {
        return Err(Status::invalid_argument(
            "prune_floor is a row floor; collapse_parents and exact_fp32_scan refuse it",
        ));
    }
    if !floor.is_finite() {
        return Err(Status::invalid_argument(format!(
            "prune_floor must be a finite score, got {floor}"
        )));
    }
    Ok(Some(floor))
}

/// Validate a start's `max_opportunistic_hops`: a bound of at least 1 on
/// what a pruning walk does past its deterministic end, on a scan that can
/// carry the tag (`untagged` says this one cannot).
pub(in crate::node) fn check_opportunistic_hops(
    hops: Option<u32>,
    floor_prune: Option<bool>,
    untagged: bool,
) -> Result<(), Status> {
    let Some(hops) = hops else {
        return Ok(());
    };
    if hops == 0 {
        return Err(Status::invalid_argument(
            "max_opportunistic_hops must be at least 1",
        ));
    }
    if floor_prune != Some(true) {
        return Err(Status::invalid_argument(
            "max_opportunistic_hops requires floor_prune = true",
        ));
    }
    if untagged {
        return Err(Status::invalid_argument(
            "collapse_parents, exact_fp32_scan and include_rerank_candidate do not carry \
             opportunistic rows; they refuse max_opportunistic_hops",
        ));
    }
    Ok(())
}

pub(in crate::node) fn check_floor_prune_options(
    index: &VectorIndex,
    floor_prune: Option<bool>,
    floor_k: Option<u32>,
    default_k: u32,
    floor_share_ppm: Option<u32>,
    floor_greediness_ppm: Option<u32>,
    floor_clamp_min: Option<u32>,
) -> Result<Option<crate::vector::FloorPruneSpec>, Status> {
    if floor_prune == Some(false) && (floor_greediness_ppm.is_some() || floor_clamp_min.is_some()) {
        return Err(Status::invalid_argument(
            "floor_greediness_ppm and floor_clamp_min require floor_prune = true",
        ));
    }
    let requested = floor_prune == Some(true)
        || (floor_prune.is_none() && (floor_greediness_ppm.is_some() || floor_clamp_min.is_some()));
    if let Some(share) = floor_share_ppm {
        if share > 1_000_000 {
            return Err(Status::invalid_argument(format!(
                "floor_share_ppm {share} must be in 0..=1000000"
            )));
        }
    }
    if !requested {
        // When `floor_k` and `floor_share_ppm` are supplied without enabling
        // floor pruning, carry them with `enabled = false` on graph providers
        // so patience early-stop still enforces the expected-share ascent gate.
        if let Some(k) = floor_k.filter(|&k| k > 0) {
            let descriptor = index.descriptor();
            if descriptor
                .capabilities
                .contains(&crate::vector::VectorCapability::PatienceEarlyStop)
            {
                return Ok(Some(crate::vector::FloorPruneSpec {
                    enabled: false,
                    floor_k: k as usize,
                    share_ppm: floor_share_ppm.unwrap_or(1_000_000),
                    greediness_ppm: 0,
                    clamp_min: crate::vector::DEFAULT_FLOOR_CLAMP_MIN as usize,
                }));
            }
        }
        return Ok(None);
    }
    let descriptor = index.descriptor();
    if !descriptor
        .capabilities
        .contains(&crate::vector::VectorCapability::FloorPruning)
    {
        return Err(Status::failed_precondition(format!(
            "vector backend {:?} does not support graph floor pruning (it does not advertise \
             floor_pruning)",
            descriptor.backend_kind
        )));
    }
    let greediness_ppm = floor_greediness_ppm.unwrap_or(0);
    if greediness_ppm > 1_000_000 {
        return Err(Status::invalid_argument(format!(
            "floor_greediness_ppm {greediness_ppm} must be in 0..=1000000"
        )));
    }
    let clamp_min = floor_clamp_min.unwrap_or(crate::vector::DEFAULT_FLOOR_CLAMP_MIN) as usize;
    let share_ppm = floor_share_ppm.unwrap_or(1_000_000);
    let resolved_k = floor_k.unwrap_or(default_k) as usize;
    Ok(Some(crate::vector::FloorPruneSpec {
        enabled: true,
        floor_k: resolved_k,
        share_ppm,
        greediness_ppm,
        clamp_min,
    }))
}

#[cfg(test)]
mod prune_floor_tests {
    use super::{check_opportunistic_hops, check_prune_floor};
    use tonic::Code;

    #[test]
    fn no_prune_floor_is_always_accepted() {
        assert_eq!(check_prune_floor(None, None, (true, true)).unwrap(), None);
    }

    #[test]
    fn a_finite_prune_floor_on_a_floor_pruning_row_walk_is_kept() {
        let kept = check_prune_floor(Some(-0.25), Some(true), (false, false)).unwrap();
        assert_eq!(kept, Some(-0.25));
    }

    #[test]
    fn a_prune_floor_without_floor_pruning_is_refused() {
        for floor_prune in [None, Some(false)] {
            let refused = check_prune_floor(Some(0.5), floor_prune, (false, false)).unwrap_err();
            assert_eq!(refused.code(), Code::InvalidArgument, "{floor_prune:?}");
        }
    }

    #[test]
    fn a_prune_floor_on_parents_or_an_exact_scan_is_refused() {
        for modes in [(true, false), (false, true)] {
            let refused = check_prune_floor(Some(0.5), Some(true), modes).unwrap_err();
            assert_eq!(refused.code(), Code::InvalidArgument, "{modes:?}");
        }
    }

    #[test]
    fn a_prune_floor_that_is_not_a_finite_score_is_refused() {
        for floor in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            let refused = check_prune_floor(Some(floor), Some(true), (false, false)).unwrap_err();
            assert_eq!(refused.code(), Code::InvalidArgument, "{floor}");
        }
    }

    #[test]
    fn an_opportunistic_bound_needs_a_floor_pruning_scan_that_carries_the_tag() {
        assert!(check_opportunistic_hops(None, None, true).is_ok());
        assert!(check_opportunistic_hops(Some(1), Some(true), false).is_ok());
        for (hops, floor_prune, untagged) in [
            (0, Some(true), false),
            (8, None, false),
            (8, Some(false), false),
            (8, Some(true), true),
        ] {
            let refused = check_opportunistic_hops(Some(hops), floor_prune, untagged);
            assert_eq!(
                refused.unwrap_err().code(),
                Code::InvalidArgument,
                "{hops} {floor_prune:?} {untagged}"
            );
        }
    }
}
