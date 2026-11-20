//! Direct Search and HybridSearch name dense selection controls without a
//! mode. Those controls run only as a resolved plan: enumeration of every
//! admitted row is an EXHAUSTIVE plan whose receipt is verified, and a
//! routing strategy is a BALANCED or FAST walk the fleet must serve.

use super::*;
use crate::dense_execution::{DenseError, DenseRequest, ResolvedDensePlan, Route};
use crate::pb::{DenseExecutionMode as Mode, DenseFilterStrategy as Strategy};

/// The dense selection controls a direct request named.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DirectControls {
    pub(crate) enumerate_all: bool,
    pub(crate) filter_strategy: i32,
    /// Patience early stop was requested: a speed technique with a budget.
    pub(crate) patience: bool,
    /// Staged top-k over owned bit planes: the BALANCED staged technique.
    pub(crate) staged: bool,
}

impl DirectControls {
    /// The plan request the controls stand for, or none for a plain search.
    fn request(self) -> Result<Option<(DenseRequest, Route)>, DenseError> {
        let strategy = Strategy::try_from(self.filter_strategy).map_err(|_| {
            DenseError::Invalid(format!("unknown filter_strategy {}", self.filter_strategy))
        })?;
        if self.staged {
            return self.staged_request(strategy);
        }
        let mode = match (self.enumerate_all, strategy) {
            (false, Strategy::Default) => return Ok(None),
            (true, Strategy::Default) => Mode::Exhaustive,
            (true, _) => {
                return Err(DenseError::Invalid(format!(
                    "enumerate_all scores every admitted row; filter_strategy {} routes a \
                     walk, so the two cannot be combined",
                    strategy.as_str_name()
                )))
            }
            (false, _) if self.patience => Mode::Fast,
            (false, _) => Mode::Balanced,
        };
        let route = if self.enumerate_all {
            Route::EnumerateAll
        } else {
            Route::Walk
        };
        let request = DenseRequest {
            mode,
            precision: crate::pb::DensePrecisionRequest::Auto,
            filter_strategy: if self.enumerate_all {
                Strategy::Default
            } else {
                strategy
            },
        };
        Ok(Some((request, route)))
    }

    /// Staged selection is its own BALANCED technique: it cannot be pinned
    /// to enumeration or budgeted. It searches the whole image, so a mask
    /// routing it names (a measured point records the one it was measured
    /// under) has nothing to steer and is not an error.
    fn staged_request(
        self,
        _strategy: Strategy,
    ) -> Result<Option<(DenseRequest, Route)>, DenseError> {
        if self.enumerate_all || self.patience {
            return Err(DenseError::Invalid(
                "staged_selection is the BALANCED staged technique; it takes no \
                 enumerate_all or patience"
                    .to_string(),
            ));
        }
        let request = DenseRequest {
            mode: Mode::Balanced,
            precision: crate::pb::DensePrecisionRequest::Auto,
            filter_strategy: Strategy::Default,
        };
        Ok(Some((request, Route::Staged)))
    }
}

impl CoordinatorServiceImpl {
    /// Resolve a direct request's controls into the plan they stand for, or
    /// none when it names none. The plan must be the route the controls ask
    /// for: a provider whose exhaustive technique is its own scan cannot be
    /// pinned to enumeration, and a routing strategy needs a graph walk.
    pub(crate) async fn direct_dense_plan(
        &self,
        controls: DirectControls,
        query_dim: usize,
    ) -> Result<Option<ResolvedDensePlan>, Status> {
        let Some((request, route)) = controls.request()? else {
            return Ok(None);
        };
        let key = DenseRequestKey {
            k: 0,
            candidate_depth: 0,
            filters: None,
        };
        let planned = self
            .resolve_dense_execution(request, query_dim, key)
            .await?;
        if planned.plan.route != route {
            return Err(Status::failed_precondition(format!(
                "the direct request's dense controls ask for {route:?}, but provider {} \
                 serves {} through {:?}",
                planned.outcome.provider_backend,
                request.mode.as_str_name(),
                planned.plan.route
            )));
        }
        Ok(Some(planned.plan))
    }
}

/// Verify a direct Search's per-shard evidence against its plan.
pub(crate) fn verify_search(
    plan: &ResolvedDensePlan,
    response: &crate::pb::SearchResponse,
) -> Result<(), Status> {
    let evidence = crate::dense_execution::Evidence {
        regimes: response.filter_regimes,
        shards: response.dense_evidence,
        tail_enumerated_rows: response.tail_enumerated_rows,
        patience_stopped: response.patience_stopped,
        shards_finished_early: response.shards_finished_early,
        shards_floor_pruned: response.shards_floor_pruned,
        requested: 0,
        returned: response.hits.len() as u64,
        rows: 0,
    };
    Ok(crate::dense_execution::verify(plan, &evidence)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn staged(filter_strategy: Strategy, patience: bool) -> DirectControls {
        DirectControls {
            enumerate_all: false,
            filter_strategy: filter_strategy as i32,
            patience,
            staged: true,
        }
    }

    /// The controls a qualified staged point or an optimize cell sends
    /// resolve to the staged plan whatever routing the point recorded.
    #[test]
    fn staged_controls_resolve_to_the_staged_plan_under_any_routing() {
        for strategy in [Strategy::Default, Strategy::Speed, Strategy::EnumerateSmall] {
            let (request, route) = staged(strategy, false).request().unwrap().unwrap();
            assert_eq!((request.mode, route), (Mode::Balanced, Route::Staged));
        }
        assert!(staged(Strategy::Speed, true).request().is_err());
    }
}
