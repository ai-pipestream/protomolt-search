//! Dense execution plan resolution against the live provider fleet.

use super::provider::DenseProviderFacts;
use super::*;
use crate::dense_execution::{DenseRequest, ProviderCaps, ResolvedDensePlan};
use crate::dense_policy::{DenseExecutionPolicy, Qualification, Qualified};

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

    fn live_identity(&self) -> crate::dense_policy::LiveIdentity {
        crate::dense_policy::LiveIdentity {
            provider_backend: self.provider.clone(),
            scoring_fingerprint: self.scoring_fingerprint.clone(),
            corpus_generation: self.generation,
            corpus_rows: self.rows,
            dimensions: self.dimensions,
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

/// What a policy decided for an AUTO request.
struct PolicyDecision {
    plan: ResolvedDensePlan,
    qualified: Option<Box<Qualified>>,
    selectivity_ppm: u32,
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
        key: DenseRequestKey<'_>,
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
        let caps = facts.caps();
        let decision = match (&self.dense_execution_policy, request.mode) {
            (Some(policy), crate::pb::DenseExecutionMode::Auto) => {
                self.decide_auto(policy, request, &facts, &caps, key)
                    .await?
            }
            _ => PolicyDecision {
                plan: crate::dense_execution::resolve(request, &caps)?,
                qualified: None,
                selectivity_ppm: 0,
            },
        };
        let mut outcome = crate::dense_execution::planned_outcome(&decision.plan);
        outcome.provider_backend = facts.provider.clone();
        outcome.quality_contract = facts.quality as i32;
        outcome.scoring_fingerprint = facts.scoring_fingerprint.clone();
        if let Some(hit) = decision.qualified {
            stamp_provenance(&mut outcome, &hit, decision.selectivity_ppm);
        }
        Ok(DensePlanned {
            plan: decision.plan,
            outcome,
            rows: facts.rows,
        })
    }

    /// AUTO consults the policy: identity first (a mismatch is an error),
    /// then the exact request key at the live selectivity. Without a
    /// qualifying point AUTO runs the exhaustive technique and says why.
    async fn decide_auto(
        &self,
        policy: &DenseExecutionPolicy,
        request: DenseRequest,
        facts: &DenseProviderFacts,
        caps: &ProviderCaps,
        key: DenseRequestKey<'_>,
    ) -> Result<PolicyDecision, Status> {
        policy
            .verify_identity(&facts.live_identity())
            .map_err(Status::failed_precondition)?;
        let selectivity_ppm = self
            .dense_filter_selectivity(key.filters, facts.rows)
            .await?;
        let shape = if self.stream_search {
            crate::pb::DenseExecutionShape::Streaming
        } else {
            crate::pb::DenseExecutionShape::Unary
        };
        let output_precision = crate::dense_execution::output_precision(&request, caps)?;
        let qualification = policy.qualify(crate::dense_policy::RequestKey {
            k: key.k,
            candidate_depth: key.candidate_depth,
            filter_selectivity_ppm: selectivity_ppm,
            output_precision,
            shape,
        });
        match qualification {
            Qualification::Qualified(hit) => Ok(PolicyDecision {
                plan: crate::dense_execution::qualified(request, caps, &hit.point)?,
                qualified: Some(hit),
                selectivity_ppm,
            }),
            Qualification::Unqualified(reason) => {
                let mut plan = crate::dense_execution::resolve(request, caps)?;
                plan.fallback_reason = reason;
                Ok(PolicyDecision {
                    plan,
                    qualified: None,
                    selectivity_ppm,
                })
            }
        }
    }
}

/// The measured evidence behind a qualified AUTO plan.
fn stamp_provenance(
    outcome: &mut crate::pb::DenseExecutionOutcome,
    hit: &Qualified,
    selectivity_ppm: u32,
) {
    outcome.policy_id = hit.policy_id.clone();
    outcome.policy_fingerprint = hit.policy_fingerprint.clone();
    outcome.policy_point = Some(hit.point);
    outcome.filter_selectivity_ppm = selectivity_ppm;
    outcome.candidate_depth = hit.point.candidates;
    outcome.evidence_scope = crate::pb::DenseEvidenceScope::SelectivityBandBenchmark as i32;
}
