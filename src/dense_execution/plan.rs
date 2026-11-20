//! Request validation and the provider matrix that resolves one dense plan.

use super::DenseError;

use crate::pb::{
    DenseExecutionMode as Mode, DenseFilterStrategy as Strategy, DensePrecisionRequest, DenseQuery,
    DenseScorePrecision as Precision, DenseTechnique,
};

/// The validated dense execution contract of one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DenseRequest {
    pub(crate) mode: Mode,
    pub(crate) precision: DensePrecisionRequest,
    pub(crate) filter_strategy: Strategy,
}

/// Refuse a missing or unknown mode, an unknown precision or routing, and
/// routing named where the planner owns it.
pub(crate) fn parse_request(query: &DenseQuery) -> Result<DenseRequest, DenseError> {
    let refuse = |why: String| DenseError::Invalid(format!("dense query: {why}"));
    let mode = match Mode::try_from(query.execution_mode) {
        Ok(Mode::Unspecified) => {
            return Err(refuse(
                "execution_mode is required: EXHAUSTIVE, BALANCED, FAST or AUTO".to_string(),
            ))
        }
        Ok(mode) => mode,
        Err(_) => {
            return Err(refuse(format!(
                "unknown execution_mode {}",
                query.execution_mode
            )))
        }
    };
    let precision = DensePrecisionRequest::try_from(query.precision)
        .map_err(|_| refuse(format!("unknown precision {}", query.precision)))?;
    let filter_strategy = Strategy::try_from(query.filter_strategy)
        .map_err(|_| refuse(format!("unknown filter_strategy {}", query.filter_strategy)))?;
    if filter_strategy != Strategy::Default && matches!(mode, Mode::Exhaustive | Mode::Auto) {
        return Err(refuse(format!(
            "filter_strategy {} applies to BALANCED and FAST; {} owns its routing",
            filter_strategy.as_str_name(),
            mode.as_str_name()
        )));
    }
    Ok(DenseRequest {
        mode,
        precision,
        filter_strategy,
    })
}

/// What the live provider fleet proved it can execute.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProviderCaps {
    pub(crate) provider: String,
    /// The precision the provider's own scores are in.
    pub(crate) native: Precision,
    /// The provider scans every admitted row and certifies completion.
    pub(crate) exhaustive_scan: bool,
    /// The provider runs a configured approximate traversal.
    pub(crate) walks: bool,
    /// The provider can pin enumeration of a mask.
    pub(crate) enumerates: bool,
    /// Every shard can select by staged top-k over owned bit planes.
    pub(crate) staged: bool,
    pub(crate) patience: bool,
    /// The provider streams candidates, which a settle window needs.
    pub(crate) candidate_stream: bool,
    /// Graph walks prune against a shared score floor.
    pub(crate) floor_pruning: bool,
    /// Physical rows across the fleet: the depth an FP32 row scan fetches.
    pub(crate) rows: u64,
}

/// How the coordinator runs the resolved plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Route {
    /// The provider's own exhaustive scan at its native precision.
    NativeScan,
    /// Pinned enumeration of every admitted row on a graph provider.
    EnumerateAll,
    /// Every admitted row fetched from the quantized scan, then scored in
    /// FP32 from the original rows.
    Fp32AllRows,
    /// A graph walk under a built-in preset or a measured point.
    Walk,
    /// Staged top-k over quantized bit planes.
    Staged,
    /// A quantized candidate pool rescored in FP32.
    Fp32Pool,
}

/// A versioned built-in approximate preset: controls, never a recall claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Preset {
    pub(crate) name: &'static str,
    /// `(saturation_ppm, hops)` patience early stop.
    pub(crate) patience: Option<(u32, u32)>,
    pub(crate) default_strategy: Strategy,
}

/// BALANCED on a graph: the request's depth as the beam, small masks enumerated.
pub(crate) const HNSW_BALANCED: Preset = Preset {
    name: "hnsw-balanced-v1",
    patience: None,
    default_strategy: Strategy::EnumerateSmall,
};

/// BALANCED on owned bit planes: the provider's staged top-k.
pub(crate) const STAGED_BALANCED: Preset = Preset {
    name: "bitplane-balanced-v1",
    patience: None,
    default_strategy: Strategy::Default,
};

/// FAST on a graph: beam k, patience 0.99 over 15 hops, SPEED routing.
pub(crate) const HNSW_FAST: Preset = Preset {
    name: "hnsw-fast-v1",
    patience: Some((990_000, 15)),
    default_strategy: Strategy::Speed,
};

/// One validated dense plan, carried through every route that serves it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedDensePlan {
    pub(crate) request: DenseRequest,
    pub(crate) resolved_mode: Mode,
    pub(crate) route: Route,
    pub(crate) selection_precision: Precision,
    pub(crate) output_precision: Precision,
    pub(crate) filter_strategy: Strategy,
    pub(crate) preset: Option<Preset>,
    /// The technique that selects the candidates of an FP32 pool.
    pub(crate) pool_selection: DenseTechnique,
    /// Measured evidence, not a built-in preset, admitted the technique.
    pub(crate) policy_qualified: bool,
    pub(crate) fallback_reason: String,
    pub(crate) planner_reason: String,
}

impl ResolvedDensePlan {
    pub(crate) fn approximate(&self) -> bool {
        matches!(self.route, Route::Walk | Route::Staged | Route::Fp32Pool)
    }
}

pub(crate) fn output_precision(
    request: &DenseRequest,
    caps: &ProviderCaps,
) -> Result<Precision, DenseError> {
    match request.precision {
        DensePrecisionRequest::Auto => Ok(caps.native),
        DensePrecisionRequest::Fp32 => Ok(Precision::Fp32),
        DensePrecisionRequest::Quantized if caps.native == Precision::Quantized => {
            Ok(Precision::Quantized)
        }
        DensePrecisionRequest::Quantized => Err(DenseError::Unservable(format!(
            "QUANTIZED precision was required, but provider {} scores original FP32 rows \
             and has no quantized score space",
            caps.provider
        ))),
    }
}

/// The technique a mode resolved to, before it is bound to the request.
pub(super) struct Choice {
    pub(super) mode: Mode,
    pub(super) route: Route,
    pub(super) selection: Precision,
    pub(super) preset: Option<Preset>,
    pub(super) pool: DenseTechnique,
    pub(super) reason: String,
    pub(super) fallback: String,
}

impl Choice {
    pub(super) fn new(mode: Mode, route: Route, selection: Precision, reason: &str) -> Self {
        Self {
            mode,
            route,
            selection,
            preset: None,
            pool: DenseTechnique::QuantizedScan,
            reason: reason.to_string(),
            fallback: String::new(),
        }
    }
}

/// Resolve the request against the provider matrix. AUTO never selects
/// approximation here: that needs qualifying measured evidence.
pub(crate) fn resolve(
    request: DenseRequest,
    caps: &ProviderCaps,
) -> Result<ResolvedDensePlan, DenseError> {
    let output = output_precision(&request, caps)?;
    let choice = match request.mode {
        Mode::Exhaustive => {
            let (route, selection) = exhaustive(caps, output)?;
            Choice::new(
                Mode::Exhaustive,
                route,
                selection,
                "caller required exhaustive coverage",
            )
        }
        Mode::Auto => {
            let (route, selection) = exhaustive(caps, output)?;
            Choice::new(
                Mode::Exhaustive,
                route,
                selection,
                "AUTO selected the exhaustive technique: approximation needs qualifying \
                 measured evidence",
            )
        }
        Mode::Balanced => balanced(caps, output)?,
        Mode::Fast => fast(caps, output)?,
        Mode::Unspecified => {
            return Err(DenseError::Invalid(
                "dense query: execution_mode is required".to_string(),
            ))
        }
    };
    let filter_strategy = match (choice.preset, request.filter_strategy) {
        (Some(preset), Strategy::Default) => preset.default_strategy,
        (_, strategy) => strategy,
    };
    Ok(bind(request, output, filter_strategy, choice, false))
}

/// Bind a chosen technique to the request it serves.
pub(super) fn bind(
    request: DenseRequest,
    output: Precision,
    filter_strategy: Strategy,
    choice: Choice,
    policy_qualified: bool,
) -> ResolvedDensePlan {
    ResolvedDensePlan {
        request,
        resolved_mode: choice.mode,
        route: choice.route,
        selection_precision: choice.selection,
        output_precision: output,
        filter_strategy,
        preset: choice.preset,
        pool_selection: choice.pool,
        policy_qualified,
        fallback_reason: choice.fallback,
        planner_reason: choice.reason,
    }
}

/// BALANCED: the graph preset, staged bit-plane selection, an FP32 pool
/// over either, or the disclosed same-precision exhaustive technique.
fn balanced(caps: &ProviderCaps, output: Precision) -> Result<Choice, DenseError> {
    if caps.walks {
        let mut choice = if output == caps.native {
            Choice::new(
                Mode::Balanced,
                Route::Walk,
                output,
                "BALANCED walked the graph under its built-in preset",
            )
        } else {
            Choice::new(
                Mode::Balanced,
                Route::Fp32Pool,
                caps.native,
                "BALANCED rescored the traversal's quantized candidate pool in FP32",
            )
        };
        choice.pool = DenseTechnique::HnswWalk;
        choice.preset = Some(HNSW_BALANCED);
        return Ok(choice);
    }
    if caps.exhaustive_scan && caps.staged {
        let mut choice = if output == Precision::Fp32 {
            Choice::new(
                Mode::Balanced,
                Route::Fp32Pool,
                Precision::Quantized,
                "BALANCED rescored a staged bit-plane candidate pool in FP32",
            )
        } else {
            Choice::new(
                Mode::Balanced,
                Route::Staged,
                Precision::Quantized,
                "BALANCED selected by staged top-k over bit planes",
            )
        };
        choice.pool = DenseTechnique::BitplaneStaged;
        choice.preset = Some(STAGED_BALANCED);
        return Ok(choice);
    }
    if caps.exhaustive_scan && output == Precision::Fp32 {
        let mut choice = Choice::new(
            Mode::Balanced,
            Route::Fp32Pool,
            Precision::Quantized,
            "BALANCED rescored a quantized candidate pool in FP32",
        );
        choice.fallback = "staged bit-plane selection is not available on every shard; an \
            exhaustive quantized scan selected the pool"
            .to_string();
        return Ok(choice);
    }
    let (route, selection) = exhaustive(caps, output)?;
    let mut choice = Choice::new(
        Mode::Exhaustive,
        route,
        selection,
        "BALANCED ran the same-precision exhaustive technique",
    );
    choice.fallback = format!(
        "provider {} has no balanced approximate technique available; the exhaustive \
         technique ran at the same precision",
        caps.provider
    );
    Ok(choice)
}

/// FAST: the graph's speed preset, never a substitute.
fn fast(caps: &ProviderCaps, output: Precision) -> Result<Choice, DenseError> {
    if !(caps.walks && caps.patience) {
        return Err(DenseError::Unservable(format!(
            "FAST needs a speed-oriented technique with a work budget; provider {} has \
             none, and FAST is never substituted by another mode",
            caps.provider
        )));
    }
    if output != caps.native {
        return Err(DenseError::Unservable(format!(
            "FAST on provider {} scores at its native precision only",
            caps.provider
        )));
    }
    let mut choice = Choice::new(
        Mode::Fast,
        Route::Walk,
        output,
        "FAST walked the graph under its built-in preset",
    );
    choice.preset = Some(HNSW_FAST);
    Ok(choice)
}

/// The exhaustive technique at `output` precision, or a refusal.
fn exhaustive(caps: &ProviderCaps, output: Precision) -> Result<(Route, Precision), DenseError> {
    match (caps.native, output) {
        (Precision::Fp32, Precision::Fp32) if caps.walks && caps.enumerates => {
            Ok((Route::EnumerateAll, Precision::Fp32))
        }
        (Precision::Quantized, Precision::Quantized) if caps.exhaustive_scan => {
            Ok((Route::NativeScan, Precision::Quantized))
        }
        (Precision::Quantized, Precision::Fp32) if caps.exhaustive_scan => {
            Ok((Route::Fp32AllRows, Precision::Fp32))
        }
        _ => Err(DenseError::Unservable(format!(
            "provider {} cannot score every admitted row at {} precision",
            caps.provider,
            output.as_str_name()
        ))),
    }
}
