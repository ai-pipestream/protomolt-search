//! Dense execution plan resolution against the live provider fleet.

use super::provider::DenseProviderFacts;
use super::*;
use crate::dense_execution::{DenseRequest, ProviderCaps, ResolvedDensePlan};
use crate::dense_policy::{DenseExecutionPolicy, Qualification, Qualified};

impl DenseProviderFacts {
    /// The executable capabilities the fleet proved. Staged selection is a
    /// unary technique, so a streaming coordinator does not offer it.
    fn caps(&self, streaming: bool) -> ProviderCaps {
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
            staged: self.staged && !streaming,
            patience: self.supports_patience,
            candidate_stream: self.candidate_stream,
            floor_pruning: self.floor_pruning,
            rows: self.rows,
        }
    }

    fn live_identity(&self, corpus_version: String) -> crate::dense_policy::LiveIdentity {
        crate::dense_policy::LiveIdentity {
            provider_backend: self.provider.clone(),
            scoring_fingerprint: self.scoring_fingerprint.clone(),
            corpus_version,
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

/// What `OptimizeDensePolicy` binds its evidence to.
#[derive(Debug, Clone, PartialEq)]
pub(in crate::coordinator) struct FleetProfile {
    pub(in crate::coordinator) caps: ProviderCaps,
    pub(in crate::coordinator) identity: crate::dense_policy::LiveIdentity,
    /// The host profile every shard shares, or why there is none.
    pub(in crate::coordinator) host: Result<crate::pb::DenseHostProfile, String>,
}

impl CoordinatorServiceImpl {
    /// The shard fleet's executable capabilities, identity and hardware.
    pub(in crate::coordinator) async fn dense_fleet_profile(&self) -> Result<FleetProfile, Status> {
        let facts = self.shard_dense_facts().await?;
        Ok(FleetProfile {
            caps: facts.caps(self.stream_search),
            identity: facts.live_identity(self.dense_corpus_version().await?),
            host: crate::dense_policy::shared_host(&facts.hosts),
        })
    }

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
        let caps = facts.caps(self.stream_search);
        let policy = self.dense_execution_policy.current();
        let decision = match (policy.as_deref(), request.mode) {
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

    /// The live corpus version every shard's own statistics version proves,
    /// read fresh from the primaries.
    pub async fn dense_corpus_version(&self) -> Result<String, Status> {
        let versions = self.read_query_versions(false).await?;
        let incarnations: Vec<(u64, Vec<u8>)> = versions
            .iter()
            .map(|(_, claim)| (claim.epoch, claim.incarnation()))
            .collect();
        Ok(crate::dense_policy::corpus_version(
            incarnations
                .iter()
                .map(|(epoch, incarnation)| (*epoch, incarnation.as_slice())),
        ))
    }

    /// AUTO consults the policy: identity first, then the exact request key
    /// at the live selectivity. A policy whose identity drifted from the
    /// live fleet fails closed: AUTO runs the exhaustive technique, names
    /// the drifted field, and counts the drift. Without a qualifying point
    /// AUTO runs the exhaustive technique and says why.
    async fn decide_auto(
        &self,
        policy: &DenseExecutionPolicy,
        request: DenseRequest,
        facts: &DenseProviderFacts,
        caps: &ProviderCaps,
        key: DenseRequestKey<'_>,
    ) -> Result<PolicyDecision, Status> {
        let version = match self.dense_corpus_version().await {
            Ok(version) => version,
            Err(error) => {
                let why = format!("corpus_version could not be read: {}", error.message());
                return drifted(request, caps, why);
            }
        };
        let live = facts.live_identity(version);
        if let Err(drift) = policy.verify_identity(&live) {
            return drifted(request, caps, drift);
        }
        match facts.hardware_fingerprint() {
            Ok(live) if live == policy.hardware_fingerprint() => {}
            Ok(live) => {
                return drifted(
                    request,
                    caps,
                    format!(
                        "hardware_fingerprint: policy {:?} was measured on {}, the live fleet \
                         runs on {live}",
                        policy.policy_id(),
                        policy.hardware_fingerprint()
                    ),
                )
            }
            Err(why) => return drifted(request, caps, format!("hardware_fingerprint: {why}")),
        }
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

/// A drifted policy never qualifies: the exhaustive technique runs, the
/// reason is disclosed, and the drift is counted and logged.
fn drifted(
    request: DenseRequest,
    caps: &ProviderCaps,
    drift: String,
) -> Result<PolicyDecision, Status> {
    crate::metrics::count_dense_policy_drift();
    eprintln!("warning: dense policy drift: {drift}; AUTO runs the exhaustive technique");
    let mut plan = crate::dense_execution::resolve(request, caps).map_err(|error| {
        Status::failed_precondition(format!("{drift}, and the fallback refused: {error}"))
    })?;
    plan.fallback_reason = format!("{drift}; AUTO ran the exhaustive technique");
    Ok(PolicyDecision {
        plan,
        qualified: None,
        selectivity_ppm: 0,
    })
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
