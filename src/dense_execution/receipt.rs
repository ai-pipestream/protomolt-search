//! The execution receipt: what the searched parts proved, validated against
//! the plan that asked for it.

use super::plan::{DenseExecutionError, ResolvedDensePlan, Route};
use crate::pb::{
    DenseCoverage as Coverage, DenseExecutionOutcome, DenseFilterRegimes, DenseTechnique,
    DenseTechniqueCount, DenseTermination as Termination,
};

/// Per-shard execution counts used to reject cross-shard masking of missing
/// rows, skipped-part under-reports, or over-reported part counts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ShardPartEvidence {
    pub(crate) parts_total: u32,
    pub(crate) parts_skipped: u32,
    pub(crate) parts_walked: u32,
    pub(crate) parts_enumerated: u32,
    pub(crate) parts_scanned: u32,
    pub(crate) parts_staged: u32,
    pub(crate) fp32_rows_scored: u64,
}

impl ShardPartEvidence {
    fn active(&self) -> u32 {
        self.parts_total.saturating_sub(self.parts_skipped)
    }

    fn executed(&self) -> u32 {
        self.parts_walked
            .saturating_add(self.parts_enumerated)
            .saturating_add(self.parts_scanned)
            .saturating_add(self.parts_staged)
    }
}

/// What the shards that answered in full reported for one dense selection.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Evidence {
    pub(crate) regimes: Option<DenseFilterRegimes>,
    /// Consulted non-empty shards and how many reported explicit per-part counts.
    pub(crate) consulted_shards: u32,
    pub(crate) reported_shards: u32,
    /// Per-part execution counts summed across consulted shards.
    pub(crate) parts_total: u32,
    pub(crate) parts_skipped: u32,
    pub(crate) parts_walked: u32,
    pub(crate) parts_enumerated: u32,
    pub(crate) parts_scanned: u32,
    pub(crate) parts_staged: u32,
    pub(crate) tail_enumerated_rows: u64,
    pub(crate) patience_stopped: u32,
    /// The widest beam any shard walked a graph with.
    pub(crate) widest_beam: u32,
    /// The most often any shard's walk doubled its beam.
    pub(crate) beam_doublings: u32,
    /// How often the shards' walks set out again from the graph's entry.
    pub(crate) entry_restarts: u32,
    /// Shards whose walks could not be told to go on, though unsettled.
    pub(crate) widenings_skipped: u32,
    /// Shards whose walks went on at once, on what each knew alone.
    pub(crate) widenings_at_once: u32,
    pub(crate) shards_floor_pruned: u32,
    pub(crate) fp32_rows_scored: u64,
    /// Physical rows the fleet holds.
    pub(crate) rows: u64,
    /// Individual shard reports for per-shard invariant checks.
    pub(crate) shards: Vec<ShardPartEvidence>,
}

impl Evidence {
    fn regime_walks(&self) -> u32 {
        self.regimes.map_or(0, |r| r.filter_aware + r.plain)
    }

    fn early_stops(&self) -> u32 {
        self.patience_stopped + self.shards_floor_pruned
    }

    fn active_parts(&self) -> u32 {
        self.parts_total.saturating_sub(self.parts_skipped)
    }

    fn executed_parts(&self) -> u32 {
        self.parts_walked
            .saturating_add(self.parts_enumerated)
            .saturating_add(self.parts_scanned)
            .saturating_add(self.parts_staged)
    }
}

fn validate_part_bounds(route: Route, evidence: &Evidence) -> Result<(), DenseExecutionError> {
    if evidence.parts_skipped > evidence.parts_total
        || evidence
            .shards
            .iter()
            .any(|s| s.parts_skipped > s.parts_total)
    {
        return Err(contradiction(
            route,
            "a shard reported more skipped parts than total parts",
        ));
    }
    if evidence.executed_parts() > evidence.active_parts()
        || evidence.shards.iter().any(|s| s.executed() > s.active())
    {
        return Err(contradiction(
            route,
            "executed part counts exceed active parts",
        ));
    }
    Ok(())
}

fn contradiction(route: Route, why: &str) -> DenseExecutionError {
    DenseExecutionError::ReceiptContradiction(format!(
        "dense execution receipt contradicts its {route:?} plan: {why}"
    ))
}

fn counts(entries: &[(DenseTechnique, u32)]) -> Vec<DenseTechniqueCount> {
    entries
        .iter()
        .filter(|(_, parts)| *parts > 0)
        .map(|&(technique, parts)| DenseTechniqueCount {
            technique: technique as i32,
            parts,
        })
        .collect()
}

fn check_exhaustive_fp32_shards(
    route: Route,
    active: u32,
    evidence: &Evidence,
) -> Result<(), DenseExecutionError> {
    let shards_enumerated = evidence
        .shards
        .iter()
        .all(|s| s.parts_enumerated == s.active() && s.parts_scanned == 0);
    if evidence.parts_enumerated != active || evidence.parts_scanned > 0 || !shards_enumerated {
        return Err(contradiction(
            route,
            "active parts did not all complete shard-local FP32 scanning",
        ));
    }
    if (active == 0 && evidence.fp32_rows_scored != 0)
        || evidence.fp32_rows_scored < u64::from(active)
        || evidence.shards.iter().any(|s| {
            (s.active() == 0 && s.fp32_rows_scored != 0)
                || s.fp32_rows_scored < u64::from(s.active())
        })
    {
        return Err(contradiction(
            route,
            "active parts were admitted, but an active shard did not score its admitted FP32 rows",
        ));
    }
    Ok(())
}

fn exhaustive_route_techniques(
    route: Route,
    active: u32,
    evidence: &Evidence,
) -> Result<Vec<DenseTechniqueCount>, DenseExecutionError> {
    match route {
        Route::NativeScan => {
            let shards_scanned = evidence
                .shards
                .iter()
                .all(|s| s.parts_scanned == s.active() && s.parts_enumerated == 0);
            if evidence.parts_scanned != active || evidence.parts_enumerated > 0 || !shards_scanned
            {
                return Err(contradiction(
                    route,
                    "active parts did not all complete an exhaustive quantized scan",
                ));
            }
            Ok(counts(&[(
                DenseTechnique::QuantizedScan,
                evidence.parts_scanned,
            )]))
        }
        Route::EnumerateAll => {
            let shards_enumerated = evidence
                .shards
                .iter()
                .all(|s| s.parts_enumerated == s.active() && s.parts_scanned == 0);
            if evidence.parts_enumerated != active
                || evidence.parts_scanned > 0
                || !shards_enumerated
            {
                return Err(contradiction(
                    route,
                    "active parts did not all complete pinned FP32 enumeration",
                ));
            }
            Ok(counts(&[(
                DenseTechnique::Fp32Scan,
                evidence.parts_enumerated,
            )]))
        }
        Route::Fp32AllRows => {
            check_exhaustive_fp32_shards(route, active, evidence)?;
            Ok(counts(&[(
                DenseTechnique::Fp32Scan,
                evidence.parts_enumerated,
            )]))
        }
        Route::Walk | Route::Staged | Route::Fp32Pool | Route::UncertifiedScan => {
            Err(contradiction(
                route,
                "approximate route reached exhaustive receipt validation",
            ))
        }
    }
}

/// Exhaustive routes certify only when every consulted non-empty shard reported
/// per-part accounting and every active part executed exhaustively without a
/// graph walk, staged approximation, or early stop.
fn exhaustive_receipt(
    route: Route,
    evidence: &Evidence,
) -> Result<(Vec<DenseTechniqueCount>, Coverage, Termination), DenseExecutionError> {
    if evidence.reported_shards < evidence.consulted_shards {
        return Err(contradiction(
            route,
            "not every consulted shard reported per-part execution counts",
        ));
    }
    if evidence.rows > 0 && evidence.consulted_shards > 0 && evidence.parts_total == 0 {
        return Err(contradiction(
            route,
            "non-empty consulted shards reported zero parts",
        ));
    }
    validate_part_bounds(route, evidence)?;
    if evidence.parts_walked > 0
        || evidence.regime_walks() > 0
        || evidence.parts_staged > 0
        || evidence.early_stops() > 0
    {
        return Err(contradiction(
            route,
            "a part walked a graph, ran staged selection, or stopped early",
        ));
    }
    let techniques = exhaustive_route_techniques(route, evidence.active_parts(), evidence)?;
    Ok((
        techniques,
        Coverage::ExhaustiveCertified,
        Termination::Exhausted,
    ))
}

/// Verify an exhaustive execution receipt on direct `Search` / `HybridSearch`
/// calls when `enumerate_all` or an exhaustive scan contract is active.
pub(crate) fn verify_exhaustive_scan(
    route: Route,
    evidence: &Evidence,
) -> Result<(), DenseExecutionError> {
    exhaustive_receipt(route, evidence).map(|_| ())
}

fn uncertified_remote_receipt(
    route: Route,
    evidence: &Evidence,
) -> Result<(Vec<DenseTechniqueCount>, Coverage, Termination), DenseExecutionError> {
    if evidence.consulted_shards > 0
        || evidence.parts_total > 0
        || evidence.executed_parts() > 0
        || evidence.early_stops() > 0
    {
        return Err(contradiction(
            route,
            "uncertified remote scan unexpectedly reported shard part counts",
        ));
    }
    Ok((Vec::new(), Coverage::CandidateSet, Termination::Unspecified))
}

/// Approximate routes report actual per-part walk vs enumeration counts and
/// honest termination (`EXHAUSTED` when every active part enumerated without
/// walking, `BUDGET_STOPPED` when patience stopped a walk,
/// `CONVERGED` when at least one graph walk ran to completion).
fn approximate_receipt(
    route: Route,
    pool_selection: DenseTechnique,
    evidence: &Evidence,
) -> Result<(Vec<DenseTechniqueCount>, Coverage, Termination), DenseExecutionError> {
    if route == Route::UncertifiedScan
        || (route == Route::Fp32Pool && pool_selection == DenseTechnique::Unspecified)
    {
        return uncertified_remote_receipt(route, evidence);
    }
    if evidence.reported_shards < evidence.consulted_shards {
        return Err(contradiction(
            route,
            "not every consulted shard reported per-part execution counts",
        ));
    }
    validate_part_bounds(route, evidence)?;
    let active = evidence.active_parts();
    if route == Route::Fp32Pool && pool_selection == DenseTechnique::QuantizedScan {
        let shards_scanned = evidence
            .shards
            .iter()
            .all(|s| s.parts_scanned == s.active() && s.parts_walked == 0);
        if evidence.parts_scanned != active || evidence.parts_walked > 0 || !shards_scanned {
            return Err(contradiction(
                route,
                "quantized candidate pool did not scan every active part",
            ));
        }
        let techniques = counts(&[(DenseTechnique::QuantizedScan, evidence.parts_scanned)]);
        return Ok((techniques, Coverage::CandidateSet, Termination::Exhausted));
    }
    if route == Route::Staged || pool_selection == DenseTechnique::BitplaneStaged {
        return staged_receipt(route, active, evidence);
    }
    if evidence.parts_scanned > 0 || evidence.parts_staged > 0 {
        return Err(contradiction(
            route,
            "walk route reported quantized-scan or staged parts",
        ));
    }
    let executed = evidence
        .parts_walked
        .saturating_add(evidence.parts_enumerated);
    let shard_mismatch = evidence
        .shards
        .iter()
        .any(|s| s.parts_walked.saturating_add(s.parts_enumerated) != s.active());
    if executed != active || shard_mismatch {
        return Err(contradiction(
            route,
            "walk and enumeration part counts do not match active parts",
        ));
    }
    let techniques = counts(&[
        (DenseTechnique::HnswWalk, evidence.parts_walked),
        (DenseTechnique::Fp32Scan, evidence.parts_enumerated),
    ]);
    let termination = if evidence.patience_stopped > 0 {
        Termination::BudgetStopped
    } else if evidence.parts_walked == 0 {
        Termination::Exhausted
    } else {
        Termination::Converged
    };
    Ok((techniques, Coverage::CandidateSet, termination))
}

fn staged_receipt(
    route: Route,
    active: u32,
    evidence: &Evidence,
) -> Result<(Vec<DenseTechniqueCount>, Coverage, Termination), DenseExecutionError> {
    let shards_staged = evidence
        .shards
        .iter()
        .all(|s| s.parts_staged == s.active() && s.parts_walked == 0 && s.parts_scanned == 0);
    if evidence.parts_staged != active
        || evidence.parts_walked > 0
        || evidence.parts_scanned > 0
        || !shards_staged
    {
        return Err(contradiction(
            route,
            "staged candidate selection did not run staged top-k on every active part",
        ));
    }
    let techniques = counts(&[(DenseTechnique::BitplaneStaged, evidence.parts_staged)]);
    Ok((techniques, Coverage::CandidateSet, Termination::Converged))
}

/// Stamp the plan and the validated receipt onto the outcome. Contradictory
/// evidence is an error, never a weaker certificate. `whole` is false when
/// the answer goes on without a shard: the evidence is then that of the
/// shards that answered in full, and it certifies no exhaustive coverage.
pub(crate) fn stamp(
    plan: &ResolvedDensePlan,
    evidence: &Evidence,
    whole: bool,
    outcome: &mut DenseExecutionOutcome,
) -> Result<(), DenseExecutionError> {
    let (techniques, coverage, termination) = if plan.approximate() {
        approximate_receipt(plan.route, plan.pool_selection, evidence)?
    } else {
        exhaustive_receipt(plan.route, evidence)?
    };
    outcome.techniques = techniques;
    outcome.coverage = if whole {
        coverage as i32
    } else {
        Coverage::CandidateSet as i32
    };
    outcome.termination = termination as i32;
    outcome.filter_regimes = evidence.regimes;
    outcome.tail_enumerated_rows = evidence.tail_enumerated_rows;
    outcome.patience_stopped = evidence.patience_stopped;
    outcome.widest_beam = evidence.widest_beam;
    outcome.beam_doublings = evidence.beam_doublings;
    outcome.entry_restarts = evidence.entry_restarts;
    outcome.widenings_skipped = evidence.widenings_skipped;
    outcome.widenings_at_once = evidence.widenings_at_once;
    outcome.shards_floor_pruned = evidence.shards_floor_pruned;
    Ok(())
}

/// The plan's request-side facts on a fresh outcome.
pub(crate) fn planned_outcome(plan: &ResolvedDensePlan) -> DenseExecutionOutcome {
    DenseExecutionOutcome {
        requested_mode: plan.request.mode as i32,
        resolved_mode: plan.resolved_mode as i32,
        requested_precision: plan.request.precision as i32,
        selection_precision: plan.selection_precision as i32,
        output_precision: plan.output_precision as i32,
        filter_strategy: plan.filter_strategy as i32,
        preset: plan.preset.map(|p| p.name.to_string()).unwrap_or_default(),
        policy_qualified: plan.policy_qualified,
        fallback_reason: plan.fallback_reason.clone(),
        planner_reason: plan.planner_reason.clone(),
        evidence_scope: crate::pb::DenseEvidenceScope::NotApplicable as i32,
        ..Default::default()
    }
}
