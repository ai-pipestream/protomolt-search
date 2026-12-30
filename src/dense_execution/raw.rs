//! Validation of raw dense controls on direct `Search` and `HybridSearch` RPCs.

use super::plan::{DenseExecutionError, ProviderCaps};
use crate::pb::DenseFilterStrategy as Strategy;
use crate::pb::FloorPruneMode;

/// Raw dense execution controls carried on internal/direct `Search` and
/// `HybridSearch` requests.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RawDenseControls {
    pub(crate) collapse_parents: bool,
    pub(crate) filter_strategy: i32,
    pub(crate) enumerate_all: bool,
    pub(crate) staged_selection: bool,
    pub(crate) enumerate_max_rows: Option<u32>,
    pub(crate) patience_saturation_ppm: Option<u32>,
    pub(crate) patience_hops: Option<u32>,
    pub(crate) floor_prune: Option<bool>,
    pub(crate) floor_greediness_ppm: Option<u32>,
    pub(crate) floor_clamp_min: Option<u32>,
    /// `FloorPruneMode` as sent; `0` (unspecified) reads as `LOCAL_ONLY`.
    pub(crate) floor_prune_mode: i32,
    pub(crate) seed_depth_percent: Option<u32>,
    pub(crate) max_opportunistic_hops: Option<u32>,
}

impl RawDenseControls {
    pub(crate) fn has_any(&self) -> bool {
        self.filter_strategy != 0
            || self.enumerate_all
            || self.staged_selection
            || self.enumerate_max_rows.is_some()
            || self.patience_saturation_ppm.is_some()
            || self.patience_hops.is_some()
            || self.floor_prune.is_some()
            || self.floor_greediness_ppm.is_some()
            || self.floor_clamp_min.is_some()
            || self.floor_prune_mode != 0
            || self.seed_depth_percent.is_some()
            || self.max_opportunistic_hops.is_some()
    }
}

/// Validate raw dense controls on direct `Search` / `HybridSearch` calls and
/// check peer capabilities when `caps` is supplied.
pub(crate) fn validate_raw_controls(
    raw: &RawDenseControls,
    caps: Option<&ProviderCaps>,
) -> Result<(), DenseExecutionError> {
    let strategy = Strategy::try_from(raw.filter_strategy).map_err(|_| {
        DenseExecutionError::InvalidRequest(format!(
            "unknown dense filter_strategy {}",
            raw.filter_strategy
        ))
    })?;
    if raw.patience_saturation_ppm.is_some() != raw.patience_hops.is_some() {
        return Err(DenseExecutionError::InvalidRequest(
            "patience_saturation_ppm and patience_hops must be set together".to_string(),
        ));
    }
    if raw.floor_prune == Some(false)
        && (raw.floor_greediness_ppm.is_some() || raw.floor_clamp_min.is_some())
    {
        return Err(DenseExecutionError::InvalidRequest(
            "floor_greediness_ppm and floor_clamp_min require floor_prune = true".to_string(),
        ));
    }
    check_floor_prune_mode(raw)?;
    if raw.collapse_parents && raw.staged_selection {
        return Err(DenseExecutionError::InvalidRequest(
            "collapse_parents and staged_selection are mutually exclusive".to_string(),
        ));
    }
    let approx_controls = strategy != Strategy::Default
        || raw.enumerate_max_rows.is_some()
        || raw.patience_saturation_ppm.is_some()
        || floor_asked(raw);
    if raw.enumerate_all && (approx_controls || raw.staged_selection) {
        return Err(DenseExecutionError::InvalidRequest(
            "enumerate_all pins exhaustive enumeration and cannot be combined with \
             staged_selection, filter_strategy, enumerate_max_rows, patience, or floor pruning"
                .to_string(),
        ));
    }
    if raw.staged_selection && approx_controls {
        return Err(DenseExecutionError::InvalidRequest(
            "staged_selection is unary bit-plane selection and cannot be combined with \
             filter_strategy, enumerate_max_rows, patience, or floor pruning"
                .to_string(),
        ));
    }
    if let Some(caps) = caps {
        check_raw_caps(raw, strategy, caps)?;
    }
    Ok(())
}

/// Whether the raw controls turn floor pruning on.
fn floor_asked(raw: &RawDenseControls) -> bool {
    let (on, greediness) = (raw.floor_prune, raw.floor_greediness_ppm);
    crate::vector::FloorPruneSpec::asked(on, greediness, raw.floor_clamp_min)
}

/// A known mode; one that measures a cap only where a cap means something,
/// on a floor-pruning walk over rows, not parents; a seed depth only for such
/// a mode, or for pruning that names none and so runs `SEEDED_CAP`; and a
/// bound on opportunistic work with `BOUNDED_SHARED` and nothing else.
fn check_floor_prune_mode(raw: &RawDenseControls) -> Result<(), DenseExecutionError> {
    let refuse = |message: String| Err(DenseExecutionError::InvalidRequest(message));
    let Ok(mode) = FloorPruneMode::try_from(raw.floor_prune_mode) else {
        return refuse(format!("unknown floor_prune_mode {}", raw.floor_prune_mode));
    };
    let name = match mode {
        FloorPruneMode::SeededCap => "SEEDED_CAP",
        FloorPruneMode::BoundedShared => "BOUNDED_SHARED",
        FloorPruneMode::Unspecified | FloorPruneMode::LocalOnly => "",
    };
    match raw.max_opportunistic_hops {
        Some(0) => return refuse("max_opportunistic_hops must be at least 1".to_string()),
        Some(_) if mode != FloorPruneMode::BoundedShared => {
            return refuse(
                "max_opportunistic_hops requires floor_prune_mode BOUNDED_SHARED".to_string(),
            )
        }
        None if mode == FloorPruneMode::BoundedShared => {
            return refuse(
                "floor_prune_mode BOUNDED_SHARED requires max_opportunistic_hops".to_string(),
            )
        }
        _ => {}
    }
    let seeded_by_default =
        mode == FloorPruneMode::Unspecified && floor_asked(raw) && !raw.collapse_parents;
    match raw.seed_depth_percent {
        Some(_) if name.is_empty() && !seeded_by_default => {
            return refuse(
                "seed_depth_percent requires floor pruning under SEEDED_CAP or BOUNDED_SHARED"
                    .to_string(),
            )
        }
        Some(percent) if percent < 100 => {
            return refuse(format!("seed_depth_percent {percent} must be at least 100"))
        }
        _ => {}
    }
    if name.is_empty() {
        return Ok(());
    }
    if raw.floor_prune != Some(true) {
        return refuse(format!(
            "floor_prune_mode {name} requires floor_prune = true"
        ));
    }
    if raw.collapse_parents {
        return refuse(format!(
            "floor_prune_mode {name} caps rows and cannot be combined with collapse_parents"
        ));
    }
    Ok(())
}

fn check_raw_caps(
    raw: &RawDenseControls,
    strategy: Strategy,
    caps: &ProviderCaps,
) -> Result<(), DenseExecutionError> {
    if raw.staged_selection && !caps.staged {
        return Err(DenseExecutionError::FailedPrecondition(format!(
            "provider {} cannot serve staged_selection (staged_top_k not available on unary path)",
            caps.provider
        )));
    }
    if raw.enumerate_all && !caps.enumerates {
        return Err(DenseExecutionError::FailedPrecondition(format!(
            "provider {} cannot pin enumeration of every admitted row (mask_enumeration not advertised)",
            caps.provider
        )));
    }
    if raw.enumerate_max_rows.is_some() && !caps.enumerates {
        return Err(DenseExecutionError::FailedPrecondition(format!(
            "provider {} has no enumerate regime for enumerate_max_rows (mask_enumeration not advertised)",
            caps.provider
        )));
    }
    if strategy != Strategy::Default && !caps.walks {
        return Err(DenseExecutionError::FailedPrecondition(format!(
            "filter_strategy {} requires an approximate graph provider; provider {} does not walk",
            strategy.as_str_name(),
            caps.provider
        )));
    }
    if strategy == Strategy::EnumerateSmall && !caps.enumerates {
        return Err(DenseExecutionError::FailedPrecondition(format!(
            "filter_strategy ENUMERATE_SMALL requires mask_enumeration; provider {} does not advertise it",
            caps.provider
        )));
    }
    if raw.patience_saturation_ppm.is_some() && !caps.patience {
        return Err(DenseExecutionError::FailedPrecondition(format!(
            "provider {} does not advertise patience_early_stop",
            caps.provider
        )));
    }
    let floor_requested = floor_asked(raw);
    if floor_requested && !caps.floor_pruning {
        return Err(DenseExecutionError::FailedPrecondition(format!(
            "provider {} does not advertise floor_pruning",
            caps.provider
        )));
    }
    Ok(())
}

#[cfg(test)]
#[path = "raw_tests.rs"]
mod tests;
