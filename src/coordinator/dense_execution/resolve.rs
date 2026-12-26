//! Dense execution plan resolution against the live provider fleet.

use super::dense_status;
use super::provider::DenseProviderFacts;
use super::*;
use crate::dense_execution::{
    DenseRequest, ProviderCaps, RawDenseControls, ResolvedDensePlan, Route,
};
use crate::dense_policy::{DenseExecutionPolicy, Qualification, Qualified};

impl DenseProviderFacts {
    /// The executable capabilities the fleet proved for a route shape. Staged
    /// selection is unary-only.
    pub(super) fn caps(&self, streaming: bool) -> ProviderCaps {
        ProviderCaps {
            provider: self.provider.clone(),
            native: if self.bits_per_dimension == 32 {
                crate::pb::DenseScorePrecision::Fp32
            } else {
                crate::pb::DenseScorePrecision::Quantized
            },
            exhaustive_scan: self.exact_available(),
            uncertified_scan: self.uncertified_scan,
            fp32_sidecar: self.fp32_sidecar,
            walks: self.configured_ann(),
            enumerates: self.enumerates,
            staged: self.staged && !streaming,
            patience: self.supports_patience,
            floor_pruning: self.supports_floor_pruning,
            rows: self.rows,
        }
    }

    fn live_identity(&self) -> crate::dense_policy::LiveIdentity {
        crate::dense_policy::LiveIdentity {
            provider_backend: self.provider.clone(),
            scoring_fingerprint: self.scoring_fingerprint.clone(),
            corpus_generation: self.generation,
            corpus_rows: self.rows,
            deleted_docs: self.deleted_docs,
            dimensions: self.dimensions,
            corpus_fingerprint: self.corpus_fingerprint.clone(),
            embedding: self.embedding.clone(),
        }
    }
}

/// A shard-local FP32 scan covers the product shards' rows. It certifies the
/// clustered corpus only when the two hold the same row count; a candidate
/// pool needs no such proof, since each candidate is rescored from its own row.
fn certify_sidecar_rows(exact_rows: u64, clustered_rows: u64) -> Result<(), Status> {
    if exact_rows == clustered_rows {
        return Ok(());
    }
    Err(Status::failed_precondition(format!(
        "FP32 sidecar holds {exact_rows} rows across the product shards but the clustered \
         backend serves {clustered_rows}; an exhaustive FP32 scan of one cannot certify the other"
    )))
}

/// A plan together with the outcome the route will complete.
pub(crate) struct DensePlanned {
    pub(crate) plan: ResolvedDensePlan,
    pub(crate) outcome: crate::pb::DenseExecutionOutcome,
    /// Physical rows across the fleet.
    pub(crate) rows: u64,
    /// The transport the selection runs over.
    pub(crate) transport: DenseTransport,
}

/// What the planner, or a policy for an AUTO request, decided.
pub(super) struct PolicyDecision {
    pub(super) plan: ResolvedDensePlan,
    pub(super) qualified: Option<Box<Qualified>>,
    selectivity_ppm: u32,
    /// Whether the policy's evidence no longer held and the plan fell back
    /// to the exhaustive technique (the drift is counted once, here).
    pub(super) drifted: bool,
}

/// What `OptimizeDensePolicy` binds its evidence to.
pub(in crate::coordinator) struct FleetProfile {
    pub(in crate::coordinator) caps: ProviderCaps,
    pub(in crate::coordinator) identity: crate::dense_policy::LiveIdentity,
    pub(in crate::coordinator) hosts: Vec<crate::pb::DenseHostProfile>,
}

impl CoordinatorServiceImpl {
    /// The shard fleet's executable capabilities, identity and hardware.
    pub(in crate::coordinator) async fn dense_fleet_profile(&self) -> Result<FleetProfile, Status> {
        let facts = self.shard_dense_facts(false).await?;
        Ok(FleetProfile {
            caps: facts.caps(self.stream_search),
            identity: facts.live_identity(),
            hosts: facts.hosts.clone(),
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
        let mut sidecar_rows = None;
        let facts = match self.clustered_quality_identity().await? {
            Some(identity) => {
                if request.precision == crate::pb::DensePrecisionRequest::Fp32 {
                    sidecar_rows = self.product_fp32_sidecar_rows().await?;
                }
                // An empty collection over empty sidecars still scans to an
                // empty, certified answer.
                let fp32_sidecar = sidecar_rows.is_some_and(|rows| rows > 0 || identity.rows == 0);
                // A policy binds to the model, which the product shards state.
                let embedding = match self.dense_execution_policy.current() {
                    Some(_) => self.product_embedding().await?,
                    None => None,
                };
                DenseProviderFacts::clustered(identity, fp32_sidecar, embedding)
            }
            None => self.shard_dense_facts(false).await?,
        };
        if facts.dimensions as usize != query_dim {
            return Err(Status::failed_precondition(format!(
                "dense query dimension {query_dim} does not match live provider dimension {}",
                facts.dimensions
            )));
        }
        let (decision, transport) = match self.fixed_transport(key.route_mode) {
            Some(transport) => (
                self.decide(request, &facts, key, transport.streams(), &mut None)
                    .await?,
                transport,
            ),
            None => self.decide_single_leaf(request, &facts, key).await?,
        };
        if let (Route::Fp32AllRows, Some(exact_rows)) = (decision.plan.route, sidecar_rows) {
            certify_sidecar_rows(exact_rows, facts.rows)?;
        }
        let mut outcome = crate::dense_execution::planned_outcome(&decision.plan);
        outcome.provider_backend = facts.provider.clone();
        outcome.quality_contract = facts.quality as i32;
        outcome.scoring_fingerprint = facts.scoring_fingerprint.clone();
        if let Some(hit) = decision.qualified {
            stamp_provenance(&mut outcome, &hit, decision.selectivity_ppm);
        }
        transport.stamp(&mut outcome);
        Ok(DensePlanned {
            plan: decision.plan,
            outcome,
            rows: facts.rows,
            transport,
        })
    }

    /// Rows the product shards' FP32 sidecars hold behind a clustered
    /// backend; `None` without product shards.
    async fn product_fp32_sidecar_rows(&self) -> Result<Option<u64>, Status> {
        if self.node_addrs.is_empty() {
            return Ok(None);
        }
        // The set aborts whatever is still probing when the request ends.
        let mut probes = tokio::task::JoinSet::new();
        let deadline = self.fanout_deadline();
        for (shard, addr) in self.node_addrs.iter().enumerate() {
            let mut client = self.node_client(addr)?;
            let asked = self.shard_call(shard, deadline);
            probes.spawn(async move {
                let call = client.health(HealthRequest {});
                asked.answer("FP32 sidecar preflight", call).await
            });
        }
        let mut exact_rows = 0u64;
        while let Some(probe) = probes.join_next().await {
            let health = probe.map_err(|error| {
                Status::internal(format!("FP32 sidecar preflight failed: {error}"))
            })??;
            exact_rows = exact_rows.saturating_add(health.exact_vector_rows);
        }
        Ok(Some(exact_rows))
    }

    /// Validate raw dense controls on a direct `Search` call and check peer
    /// capabilities before dispatching to shards. A replica may answer for
    /// its primary, as it may in the search that follows.
    pub(in crate::coordinator) async fn validate_raw_dense_controls(
        &self,
        raw: &RawDenseControls,
    ) -> Result<u64, Status> {
        // Only a staged selection's capability depends on the transport.
        let streaming = self
            .raw_search_transport(raw.staged_selection, false)
            .streams();
        self.validate_raw_controls_for_route(raw, streaming, true)
            .await
    }

    /// Validate raw dense controls on a direct `HybridSearch` call, classifying
    /// transport from the fusion mode (`Decomposed` streams; other modes run
    /// unary leg rounds). Primaries only, because the lexical calls that
    /// follow ask no replica.
    pub(in crate::coordinator) async fn validate_hybrid_raw_dense_controls(
        &self,
        raw: &RawDenseControls,
        decomposed: bool,
    ) -> Result<u64, Status> {
        self.validate_raw_controls_for_route(raw, decomposed, false)
            .await
    }

    async fn validate_raw_controls_for_route(
        &self,
        raw: &RawDenseControls,
        streaming: bool,
        replicas: bool,
    ) -> Result<u64, Status> {
        crate::dense_execution::validate_raw_controls(raw, None).map_err(dense_status)?;
        if !raw.has_any() {
            return Ok(0);
        }
        let facts = match self.clustered_quality_identity().await? {
            Some(identity) => DenseProviderFacts::clustered(identity, false, None),
            None => self.shard_dense_facts(replicas).await?,
        };
        let caps = facts.caps(streaming);
        crate::dense_execution::validate_raw_controls(raw, Some(&caps)).map_err(dense_status)?;
        Ok(facts.rows)
    }

    /// Read the live corpus and provider identity a policy binds to.
    pub async fn live_dense_identity(&self) -> Result<crate::dense_policy::LiveIdentity, Status> {
        let facts = match self.clustered_quality_identity().await? {
            Some(identity) => {
                DenseProviderFacts::clustered(identity, false, self.product_embedding().await?)
            }
            None => self.shard_dense_facts(false).await?,
        };
        Ok(facts.live_identity())
    }

    /// Plan a request for one transport: through the policy for an AUTO
    /// request when one is installed, by the built-in planner otherwise.
    /// `selectivity` carries the filter selectivity across the plans of
    /// one request: it is measured (a fleet-wide membership fan-out) at
    /// most once, however many transports the request is planned for.
    pub(super) async fn decide(
        &self,
        request: DenseRequest,
        facts: &DenseProviderFacts,
        key: DenseRequestKey<'_>,
        streaming: bool,
        selectivity: &mut Option<u32>,
    ) -> Result<PolicyDecision, Status> {
        let caps = facts.caps(streaming);
        let policy = self.dense_execution_policy.current();
        match (policy.as_deref(), request.mode) {
            (Some(policy), crate::pb::DenseExecutionMode::Auto) => {
                self.decide_auto(policy, request, facts, key, streaming, selectivity)
                    .await
            }
            _ => Ok(PolicyDecision {
                plan: crate::dense_execution::resolve(request, &caps).map_err(dense_status)?,
                qualified: None,
                selectivity_ppm: 0,
                drifted: false,
            }),
        }
    }

    async fn decide_auto(
        &self,
        policy: &DenseExecutionPolicy,
        request: DenseRequest,
        facts: &DenseProviderFacts,
        key: DenseRequestKey<'_>,
        streaming: bool,
        selectivity: &mut Option<u32>,
    ) -> Result<PolicyDecision, Status> {
        let caps = &facts.caps(streaming);
        let slot = &self.dense_execution_policy;
        if let Err(drift) = check_policy_drift(policy, facts) {
            return auto_drift_fallback(slot, request, caps, drift, 0);
        }
        if let Some(reason) = unmeasured_route(key) {
            return unqualified(request, caps, reason.to_string(), 0);
        }
        let selectivity_ppm = match *selectivity {
            Some(ppm) => ppm,
            None => {
                let ppm = self
                    .dense_filter_selectivity(key.filters, facts.rows)
                    .await?;
                *selectivity.insert(ppm)
            }
        };
        let shape = if streaming {
            crate::pb::DenseExecutionShape::Streaming
        } else {
            crate::pb::DenseExecutionShape::Unary
        };
        let output_precision =
            crate::dense_execution::output_precision(&request, caps).map_err(dense_status)?;
        let qualification = policy.qualify(crate::dense_policy::RequestKey {
            k: key.k,
            candidate_depth: key.candidate_depth,
            filter_selectivity_ppm: selectivity_ppm,
            output_precision,
            shape,
        });
        match qualification {
            Qualification::Qualified(hit) => {
                match crate::dense_execution::qualified(request, caps, &hit.point) {
                    Ok(plan) => Ok(PolicyDecision {
                        plan,
                        qualified: Some(hit),
                        selectivity_ppm,
                        drifted: false,
                    }),
                    Err(crate::dense_execution::DenseExecutionError::FailedPrecondition(drift)) => {
                        auto_drift_fallback(slot, request, caps, drift, selectivity_ppm)
                    }
                    Err(err) => Err(dense_status(err)),
                }
            }
            Qualification::Unqualified(reason) => {
                unqualified(request, caps, reason, selectivity_ppm)
            }
        }
    }
}

/// Why no measured point describes this route, when none can: a decomposed
/// composite opens its walk under a floor seeded from the lexical leg, which
/// no point measures.
fn unmeasured_route(key: DenseRequestKey<'_>) -> Option<&'static str> {
    (key.route_mode == DenseRouteMode::CompositeDecomposed).then_some(
        "a decomposed composite seeds its dense walk from the lexical leg's floor; no policy \
         point measures that walk",
    )
}

/// The plan of an AUTO request no point qualified: the exhaustive plan,
/// carrying why.
fn unqualified(
    request: DenseRequest,
    caps: &ProviderCaps,
    reason: String,
    selectivity_ppm: u32,
) -> Result<PolicyDecision, Status> {
    let mut plan = crate::dense_execution::resolve(request, caps).map_err(dense_status)?;
    plan.fallback_reason = reason;
    Ok(PolicyDecision {
        plan,
        qualified: None,
        selectivity_ppm,
        drifted: false,
    })
}

/// The plan of an AUTO request whose policy drifted from the live fleet: the
/// exhaustive plan, carrying the drift. The drift is counted on the slot that
/// served the policy before that plan is resolved, so it is counted too when
/// the provider has no exhaustive technique and the request is refused.
fn auto_drift_fallback(
    slot: &crate::dense_policy::PolicySlot,
    request: DenseRequest,
    caps: &ProviderCaps,
    drift: String,
    selectivity_ppm: u32,
) -> Result<PolicyDecision, Status> {
    slot.record_drift();
    eprintln!("warning: {drift}; AUTO falling back to exhaustive execution");
    let mut plan = crate::dense_execution::resolve(request, caps).map_err(|err| {
        dense_status(
            crate::dense_execution::DenseExecutionError::FailedPrecondition(format!(
                "{drift}; {err}"
            )),
        )
    })?;
    plan.fallback_reason = drift;
    Ok(PolicyDecision {
        plan,
        qualified: None,
        selectivity_ppm,
        drifted: true,
    })
}

fn check_policy_drift(
    policy: &DenseExecutionPolicy,
    facts: &DenseProviderFacts,
) -> Result<(), String> {
    policy.verify_identity(&facts.live_identity())?;
    let live_hardware = facts.hardware_fingerprint();
    if policy.hardware_fingerprint() != live_hardware {
        return Err(format!(
            "policy {:?} hardware_fingerprint {} was measured on other hardware than the \
             live fleet's {live_hardware}; run optimize on this fleet",
            policy.policy_id(),
            policy.hardware_fingerprint()
        ));
    }
    Ok(())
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
