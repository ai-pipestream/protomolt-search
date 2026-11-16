//! Dense execution plan resolution against the live provider fleet.

use super::provider::DenseProviderFacts;
use super::*;
use crate::dense_execution::{DenseRequest, ProviderCaps, ResolvedDensePlan};

impl DenseProviderFacts {
    /// The executable capabilities the fleet proved.
    fn caps(&self) -> ProviderCaps {
        ProviderCaps {
            provider: self.provider.clone(),
            native: if self.bits_per_dimension == 32 {
                crate::pb::DenseScorePrecision::Fp32
            } else {
                crate::pb::DenseScorePrecision::Quantized
            },
            exhaustive_scan: self.exact_available(),
            walks: self.configured_ann(),
            enumerates: self.enumerates,
            patience: self.supports_patience,
            rows: self.rows,
        }
    }
}

/// A plan together with the outcome the route will complete.
pub(crate) struct DensePlanned {
    pub(crate) plan: ResolvedDensePlan,
    pub(crate) outcome: crate::pb::DenseExecutionOutcome,
    /// Physical rows across the fleet, the depth an FP32 row scan fetches.
    pub(crate) rows: u64,
}

impl CoordinatorServiceImpl {
    /// Prove the dense execution contract against every live shard before a
    /// dense route runs. Provider identity is generation-wide: mixed
    /// providers, score spaces, precisions or dimensions are refused rather
    /// than hidden behind one coordinator response.
    pub(crate) async fn resolve_dense_execution(
        &self,
        request: DenseRequest,
        query_dim: usize,
    ) -> Result<DensePlanned, Status> {
        let facts = match self.clustered_quality_identity().await? {
            Some(identity) => DenseProviderFacts::clustered(identity),
            None => self.shard_dense_facts().await?,
        };
        if facts.dimensions as usize != query_dim {
            return Err(Status::failed_precondition(format!(
                "dense query dimension {query_dim} does not match live provider dimension {}",
                facts.dimensions
            )));
        }
        if request.mode == crate::pb::DenseExecutionMode::Auto {
            self.refuse_unqualified_policy()?;
        }
        let plan = crate::dense_execution::resolve(request, &facts.caps())?;
        let mut outcome = crate::dense_execution::planned_outcome(&plan);
        outcome.provider_backend = facts.provider.clone();
        outcome.quality_contract = facts.quality as i32;
        outcome.scoring_fingerprint = facts.scoring_fingerprint.clone();
        Ok(DensePlanned {
            plan,
            outcome,
            rows: facts.rows,
        })
    }

    /// An installed policy in the version-1 schema cannot qualify a plan of
    /// this contract; AUTO refuses rather than ignoring it.
    fn refuse_unqualified_policy(&self) -> Result<(), Status> {
        match &self.dense_execution_policy {
            Some(policy) => Err(Status::failed_precondition(format!(
                "dense execution policy {:?} uses the version-1 schema, which cannot \
                 qualify dense execution plans; remove it to let AUTO run the exhaustive \
                 technique",
                policy.policy_id()
            ))),
            None => Ok(()),
        }
    }
}
