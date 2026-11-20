//! The execution receipt: what the searched parts proved, validated against
//! the plan that asked for it.

use super::plan::{ResolvedDensePlan, Route};
use super::DenseError;
use crate::pb::{
    DenseCoverage as Coverage, DenseExecutionOutcome, DenseFilterRegimes, DenseSelectionEvidence,
    DenseTechnique, DenseTechniqueCount, DenseTermination as Termination,
};

/// What the shards reported for one dense selection.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Evidence {
    pub(crate) regimes: Option<DenseFilterRegimes>,
    /// Per-shard counts; absent when no route reported them, which never
    /// certifies anything.
    pub(crate) shards: Option<DenseSelectionEvidence>,
    pub(crate) tail_enumerated_rows: u64,
    pub(crate) patience_stopped: u32,
    pub(crate) shards_finished_early: u32,
    pub(crate) shards_floor_pruned: u32,
    /// Rows the selection was asked for and rows it returned.
    pub(crate) requested: u64,
    pub(crate) returned: u64,
    /// Physical rows the fleet holds.
    pub(crate) rows: u64,
}

impl Evidence {
    fn walks(&self) -> u32 {
        self.regimes.map_or(0, |r| r.filter_aware + r.plain)
    }

    fn enumerated(&self) -> u32 {
        self.regimes.map_or(0, |r| r.enumerate)
    }

    fn early_stops(&self) -> u32 {
        self.patience_stopped + self.shards_finished_early + self.shards_floor_pruned
    }
}

fn contradiction(route: Route, why: &str) -> DenseError {
    DenseError::Contradiction(format!(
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

/// Every consulted shard must have reported, by itself, the coverage the
/// route certifies. Fleet-wide sums cannot show that one shard walked while
/// the others enumerated.
fn every_shard(route: Route, evidence: &Evidence) -> Result<DenseSelectionEvidence, DenseError> {
    let shards = evidence
        .shards
        .ok_or_else(|| contradiction(route, "no per-shard evidence was reported"))?;
    if evidence.walks() > 0 || evidence.early_stops() > 0 {
        return Err(contradiction(
            route,
            "a part walked a graph or stopped early",
        ));
    }
    if shards.shards_unwalked != shards.shards_consulted {
        return Err(contradiction(
            route,
            &format!(
                "{} of {} consulted shards did not report an unwalked, finished selection",
                shards.shards_consulted - shards.shards_unwalked.min(shards.shards_consulted),
                shards.shards_consulted
            ),
        ));
    }
    let enumerating = matches!(route, Route::EnumerateAll);
    if enumerating && shards.shards_enumerated != shards.shards_consulted {
        return Err(contradiction(
            route,
            &format!(
                "{} of {} consulted shards did not report enumerating every part",
                shards.shards_consulted - shards.shards_enumerated.min(shards.shards_consulted),
                shards.shards_consulted
            ),
        ));
    }
    Ok(shards)
}

/// Exhaustive routes certify only when every consulted shard proved it.
fn exhaustive_receipt(
    route: Route,
    evidence: &Evidence,
) -> Result<(Vec<DenseTechniqueCount>, Coverage, Termination), DenseError> {
    let shards = every_shard(route, evidence)?;
    let techniques = match route {
        Route::NativeScan => counts(&[(DenseTechnique::QuantizedScan, shards.parts)]),
        Route::EnumerateAll => counts(&[(
            DenseTechnique::Fp32Scan,
            evidence.enumerated() + shards.tail_parts,
        )]),
        Route::Fp32AllRows => {
            if evidence.requested <= evidence.rows || evidence.returned >= evidence.requested {
                return Err(contradiction(
                    route,
                    "the row scan did not run dry past every row the fleet holds",
                ));
            }
            counts(&[
                (DenseTechnique::QuantizedScan, shards.parts),
                (DenseTechnique::Fp32Scan, shards.parts),
            ])
        }
        Route::Walk | Route::Staged | Route::Fp32Pool => {
            return Err(contradiction(route, "an approximate route cannot certify"))
        }
    };
    Ok((
        techniques,
        Coverage::ExhaustiveCertified,
        Termination::Exhausted,
    ))
}

/// Approximate routes report a candidate set and why they stopped. Part
/// counts come from the shards' reports and are never invented.
fn approximate_receipt(
    route: Route,
    pool_selection: DenseTechnique,
    evidence: &Evidence,
) -> (Vec<DenseTechniqueCount>, Coverage, Termination) {
    let parts = evidence.shards.map_or(0, |s| s.parts);
    if route == Route::Fp32Pool && pool_selection == DenseTechnique::QuantizedScan {
        let techniques = counts(&[(DenseTechnique::QuantizedScan, parts)]);
        return (techniques, Coverage::CandidateSet, Termination::Exhausted);
    }
    if route == Route::Staged || pool_selection == DenseTechnique::BitplaneStaged {
        let techniques = counts(&[(DenseTechnique::BitplaneStaged, parts)]);
        return (techniques, Coverage::CandidateSet, Termination::Converged);
    }
    let walked = match evidence.regimes {
        Some(_) => evidence.walks(),
        None => parts,
    };
    let tails = evidence.shards.map_or(0, |s| s.tail_parts);
    let techniques = counts(&[
        (DenseTechnique::HnswWalk, walked),
        (DenseTechnique::Fp32Scan, evidence.enumerated() + tails),
    ]);
    let termination = if evidence.patience_stopped + evidence.shards_finished_early > 0 {
        Termination::BudgetStopped
    } else {
        Termination::Converged
    };
    (techniques, Coverage::CandidateSet, termination)
}

/// Stamp the plan and the validated receipt onto the outcome. Contradictory
/// evidence is an error, never a weaker certificate.
pub(crate) fn stamp(
    plan: &ResolvedDensePlan,
    evidence: &Evidence,
    outcome: &mut DenseExecutionOutcome,
) -> Result<(), DenseError> {
    let (techniques, coverage, termination) = if plan.approximate() {
        approximate_receipt(plan.route, plan.pool_selection, evidence)
    } else {
        exhaustive_receipt(plan.route, evidence)?
    };
    outcome.techniques = techniques;
    outcome.coverage = coverage as i32;
    outcome.termination = termination as i32;
    outcome.filter_regimes = evidence.regimes;
    outcome.tail_enumerated_rows = evidence.tail_enumerated_rows;
    outcome.patience_stopped = evidence.patience_stopped;
    outcome.shards_finished_early = evidence.shards_finished_early;
    outcome.shards_floor_pruned = evidence.shards_floor_pruned;
    Ok(())
}

/// Validate the shards' evidence against the plan without publishing an
/// outcome: the check a direct Search or HybridSearch runs.
pub(crate) fn verify(plan: &ResolvedDensePlan, evidence: &Evidence) -> Result<(), DenseError> {
    if !plan.approximate() {
        exhaustive_receipt(plan.route, evidence)?;
    }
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
