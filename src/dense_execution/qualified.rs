//! AUTO through measured evidence: the technique a qualifying policy point
//! measured, served under the controls it was measured with.

use tonic::Status;

use super::plan::{bind, Choice, DenseRequest, ProviderCaps, ResolvedDensePlan, Route};
use crate::pb::{
    DenseExecutionMode as Mode, DenseFilterStrategy as Strategy, DensePolicyPoint,
    DenseScorePrecision as Precision, DenseTechnique,
};

/// The live provider must serve every regime the point was measured under;
/// evidence never transfers to a technique it did not measure.
fn check_capabilities(point: &DensePolicyPoint, caps: &ProviderCaps) -> Result<(), Status> {
    let refuse = |what: &str| {
        Err(Status::failed_precondition(format!(
            "the qualifying policy point k={} depth {} was measured with {what}, which \
             provider {} cannot serve",
            point.k, point.candidates, caps.provider
        )))
    };
    match DenseTechnique::try_from(point.technique) {
        Ok(DenseTechnique::HnswWalk) if !caps.walks => return refuse("a graph walk"),
        _ => {}
    }
    if point.enumerate_max_rows.is_some() && !caps.enumerates {
        return refuse("an enumerate threshold");
    }
    if point.patience_hops.is_some() && !caps.patience {
        return refuse("patience early stopping");
    }
    if point.selection_precision != caps.native as i32 {
        return refuse("another selection precision");
    }
    Ok(())
}

/// The plan a qualifying point admits for an AUTO request.
pub(crate) fn qualified(
    request: DenseRequest,
    caps: &ProviderCaps,
    point: &DensePolicyPoint,
) -> Result<ResolvedDensePlan, Status> {
    check_capabilities(point, caps)?;
    let mode = Mode::try_from(point.mode).unwrap_or(Mode::Balanced);
    let output = Precision::try_from(point.output_precision).unwrap_or(caps.native);
    let selection = caps.native;
    let route = if output == selection {
        Route::Walk
    } else {
        Route::Fp32Pool
    };
    let mut choice = Choice::new(
        mode,
        route,
        selection,
        &format!(
            "AUTO selected {} through a measured policy point (k={} depth {}, recall {} \
             ppm)",
            mode.as_str_name(),
            point.k,
            point.candidates,
            point.measured_recall_ppm
        ),
    );
    choice.pool = DenseTechnique::HnswWalk;
    let strategy = Strategy::try_from(point.filter_strategy).unwrap_or(Strategy::Default);
    Ok(bind(request, output, strategy, choice, true))
}
