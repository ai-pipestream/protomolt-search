//! The execution receipt: what the searched parts proved, validated against
//! the plan that asked for it.

use tonic::Status;

use super::plan::{ResolvedDensePlan, Route};
use crate::pb::{
    DenseCoverage as Coverage, DenseExecutionOutcome, DenseFilterRegimes, DenseTechnique,
    DenseTechniqueCount, DenseTermination as Termination,
};

/// What the shards reported for one dense selection.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Evidence {
    pub(crate) regimes: Option<DenseFilterRegimes>,
    /// Searched segments (sealed parts plus tails) across the fleet.
    pub(crate) parts: u32,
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

    fn early_stops(&self) -> u32 {
        self.patience_stopped + self.shards_finished_early + self.shards_floor_pruned
    }
}

fn contradiction(route: Route, why: &str) -> Status {
    Status::internal(format!(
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

/// Exhaustive routes certify only when no part walked or stopped early.
fn exhaustive_receipt(
    route: Route,
    evidence: &Evidence,
) -> Result<(Vec<DenseTechniqueCount>, Coverage, Termination), Status> {
    if evidence.walks() > 0 || evidence.early_stops() > 0 {
        return Err(contradiction(
            route,
            "a part walked a graph or stopped early",
        ));
    }
    let parts = evidence.parts.max(1);
    let techniques = match route {
        Route::NativeScan => counts(&[(DenseTechnique::QuantizedScan, parts)]),
        Route::EnumerateAll => {
            let enumerated = evidence.regimes.map_or(0, |r| r.enumerate);
            if evidence.returned > 0 && enumerated == 0 {
                return Err(contradiction(route, "no part reported enumeration"));
            }
            counts(&[(DenseTechnique::Fp32Scan, enumerated.max(1))])
        }
        Route::Fp32AllRows => {
            if evidence.requested < evidence.rows {
                return Err(contradiction(
                    route,
                    "the row scan fetched fewer rows than the fleet holds",
                ));
            }
            counts(&[
                (DenseTechnique::QuantizedScan, parts),
                (DenseTechnique::Fp32Scan, parts),
            ])
        }
        Route::Walk | Route::Fp32Pool => unreachable!("approximate routes"),
    };
    Ok((
        techniques,
        Coverage::ExhaustiveCertified,
        Termination::Exhausted,
    ))
}

/// Approximate routes report a candidate set and why they stopped.
fn approximate_receipt(
    route: Route,
    pool_selection: DenseTechnique,
    evidence: &Evidence,
) -> (Vec<DenseTechniqueCount>, Coverage, Termination) {
    let parts = evidence.parts.max(1);
    if route == Route::Fp32Pool && pool_selection == DenseTechnique::QuantizedScan {
        let techniques = counts(&[(DenseTechnique::QuantizedScan, parts)]);
        return (techniques, Coverage::CandidateSet, Termination::Exhausted);
    }
    let enumerated = evidence.regimes.map_or(0, |r| r.enumerate);
    let walked = match evidence.regimes {
        Some(_) => evidence.walks(),
        None => parts,
    };
    let tail = u32::from(evidence.tail_enumerated_rows > 0);
    let techniques = counts(&[
        (DenseTechnique::HnswWalk, walked),
        (DenseTechnique::Fp32Scan, enumerated + tail),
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
) -> Result<(), Status> {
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
