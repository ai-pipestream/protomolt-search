//! The dense execution contract. A request names a selection mode and a
//! score precision; [`resolve`] binds them to one validated
//! [`ResolvedDensePlan`] against the live provider's proven capabilities,
//! and [`stamp`] validates what the searched parts report against that plan
//! before the outcome is published. Contradictory receipts are errors, and
//! FP32 rescoring of a candidate pool never certifies exhaustive coverage.
//! The core is transport-free: it refuses with [`DenseError`].

mod error;
mod plan;
mod qualified;
mod receipt;
#[cfg(test)]
mod tests;
#[cfg(test)]
use plan::{HNSW_BALANCED, HNSW_FAST};

pub(crate) use error::DenseError;
pub(crate) use plan::{
    output_precision, parse_request, resolve, DenseRequest, ProviderCaps, ResolvedDensePlan, Route,
};
pub(crate) use qualified::qualified;
pub(crate) use receipt::{planned_outcome, stamp, verify, Evidence};

impl crate::pb::DenseQuery {
    /// A dense leaf over `vector` that requires exhaustive coverage at the
    /// provider's native precision.
    pub fn exhaustive(vector: Vec<f32>) -> Self {
        Self {
            vector,
            execution_mode: crate::pb::DenseExecutionMode::Exhaustive as i32,
            ..Default::default()
        }
    }

    /// A BALANCED dense leaf over `vector` under a named routing, at the
    /// provider's native precision.
    pub fn balanced(vector: Vec<f32>, filter_strategy: crate::pb::DenseFilterStrategy) -> Self {
        Self {
            vector,
            execution_mode: crate::pb::DenseExecutionMode::Balanced as i32,
            filter_strategy: filter_strategy as i32,
            ..Default::default()
        }
    }

    /// A dense leaf over `vector` under an explicit mode and precision.
    pub fn planned(
        vector: Vec<f32>,
        mode: crate::pb::DenseExecutionMode,
        precision: crate::pb::DensePrecisionRequest,
    ) -> Self {
        Self {
            vector,
            execution_mode: mode as i32,
            precision: precision as i32,
            ..Default::default()
        }
    }
}
