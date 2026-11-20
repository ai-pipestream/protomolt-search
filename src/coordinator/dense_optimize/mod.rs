//! `OptimizeDensePolicy`: measure the dense techniques this fleet serves on
//! its own hardware against the exhaustive technique for the same sample
//! queries, through the Query route requests take, and write the version-2
//! policy AUTO routes through. Each `(k, depth, technique, precision)` cell
//! records the worst sample query's recall and both techniques' latency, so
//! AUTO selects a point only where it met the target and measured faster.
//! One sweep runs at a time, and a corpus that moved while it ran discards
//! its evidence.

mod measure;

use std::time::{Duration, Instant};

use tonic::Status;

use self::measure::{run, Cell, Run, Technique};
use super::CoordinatorServiceImpl;
use crate::dense_execution::{HNSW_BALANCED, HNSW_FAST};
use crate::pb::{
    DenseExecutionMode as Mode, DenseExecutionPolicyDocument, DenseExecutionShape,
    DenseFilterStrategy as Strategy, DensePolicyPoint, DensePrecisionRequest,
    DenseScorePrecision as Precision, DenseTechnique, OptimizeDensePolicyRequest,
    OptimizeDensePolicyResponse,
};

const DEFAULT_KS: [u32; 4] = [10, 100, 1_000, 10_000];
const MAX_RUNTIME_MS: u32 = 3_600_000;

/// What the sweep measured.
struct Sweep {
    points: Vec<DensePolicyPoint>,
    cells: u32,
    truncated: bool,
}

/// The fleet facts a sweep binds its evidence to.
struct Fleet {
    profile: super::dense_execution::FleetProfile,
    host: crate::pb::DenseHostProfile,
    shape: DenseExecutionShape,
}

fn refuse(why: impl Into<String>) -> Status {
    Status::invalid_argument(format!("optimize dense policy: {}", why.into()))
}

fn validate(req: &OptimizeDensePolicyRequest) -> Result<(), Status> {
    if req.policy_id.trim().is_empty() || req.embedding_model.trim().is_empty() {
        return Err(refuse("policy_id and embedding_model are required"));
    }
    if !(1..=1_000_000).contains(&req.target_recall_ppm) {
        return Err(refuse("target_recall_ppm must be in 1..=1000000"));
    }
    if !(1..=MAX_RUNTIME_MS).contains(&req.max_runtime_ms) {
        return Err(refuse(format!(
            "max_runtime_ms bounds the sweep and must be in 1..={MAX_RUNTIME_MS}"
        )));
    }
    if req.query_vectors.is_empty() {
        return Err(refuse("at least one sample query vector is required"));
    }
    Ok(())
}

/// The requested k bands, deduplicated and ascending, that fit `limit`.
fn requested_ks(req: &OptimizeDensePolicyRequest, limit: u64) -> Result<Vec<u32>, Status> {
    let mut ks = match req.k.as_slice() {
        [] => DEFAULT_KS.to_vec(),
        ks => ks.to_vec(),
    };
    ks.sort_unstable();
    ks.dedup();
    ks.retain(|k| *k > 0 && u64::from(*k) <= limit);
    if ks.is_empty() {
        return Err(refuse(format!(
            "no requested k is in 1..={limit}, the coordinator's max_k and the corpus rows"
        )));
    }
    Ok(ks)
}

/// The approximate techniques the fleet serves, each with the controls its
/// built-in preset runs under.
fn techniques(caps: &crate::dense_execution::ProviderCaps) -> Vec<Technique> {
    let walk = |mode, preset: crate::dense_execution::Preset| Technique {
        mode,
        technique: DenseTechnique::HnswWalk,
        strategy: preset.default_strategy,
        patience: preset.patience,
    };
    let mut out = Vec::new();
    if caps.walks {
        out.push(walk(Mode::Balanced, HNSW_BALANCED));
        if caps.patience {
            out.push(walk(Mode::Fast, HNSW_FAST));
        }
    }
    if caps.staged {
        out.push(Technique {
            mode: Mode::Balanced,
            technique: DenseTechnique::BitplaneStaged,
            strategy: Strategy::Speed,
            patience: None,
        });
    }
    out
}

/// The native exhaustive technique a direct Search truth runs: pinned
/// enumeration on a graph provider, the provider's own scan otherwise.
fn exhaustive_technique(caps: &crate::dense_execution::ProviderCaps) -> Technique {
    let enumerates = caps.walks && caps.enumerates;
    Technique {
        mode: Mode::Exhaustive,
        technique: if enumerates {
            DenseTechnique::Fp32Scan
        } else {
            DenseTechnique::QuantizedScan
        },
        strategy: Strategy::Default,
        patience: None,
    }
}

/// The output precisions a fleet's points are measured at: the native one,
/// and FP32 too on a quantized provider, whose FP32 pool is a distinct
/// technique AUTO serves.
fn precisions(caps: &crate::dense_execution::ProviderCaps) -> Vec<Precision> {
    match caps.native {
        Precision::Quantized => vec![Precision::Quantized, Precision::Fp32],
        native => vec![native],
    }
}

fn request_precision(precision: Precision) -> DensePrecisionRequest {
    match precision {
        Precision::Fp32 => DensePrecisionRequest::Fp32,
        _ => DensePrecisionRequest::Quantized,
    }
}

/// One measured cell as a policy point.
fn point(
    cell: &Cell,
    technique: &Technique,
    (approximate, exhaustive): (&Run, &Run),
    fleet: &Fleet,
) -> DensePolicyPoint {
    let (approximate_p50_us, approximate_p99_us, approximate_qps) = approximate.latency();
    let (exhaustive_p50_us, exhaustive_p99_us, exhaustive_qps) = exhaustive.latency();
    let strategy = match technique.strategy {
        Strategy::Default => Strategy::Speed,
        strategy => strategy,
    };
    let output = match cell.precision {
        DensePrecisionRequest::Fp32 => Precision::Fp32,
        _ => fleet.profile.caps.native,
    };
    DensePolicyPoint {
        k: cell.k,
        filter_selectivity_ppm_min: 1_000_000,
        filter_selectivity_ppm_max: 1_000_000,
        candidates: cell.depth,
        measured_recall_ppm: approximate.min_recall_ppm(exhaustive, cell.k as usize),
        patience_saturation_ppm: technique.patience.map(|(ppm, _)| ppm),
        patience_hops: technique.patience.map(|(_, hops)| hops),
        mode: technique.mode as i32,
        technique: technique.technique as i32,
        selection_precision: fleet.profile.caps.native as i32,
        output_precision: output as i32,
        filter_strategy: strategy as i32,
        shape: fleet.shape as i32,
        approximate_p50_us,
        approximate_p99_us,
        exhaustive_p50_us,
        exhaustive_p99_us,
        approximate_qps,
        exhaustive_qps,
        ..Default::default()
    }
}

/// Candidate depths for `k`: k, 2k, 4k and 8k within `limit`.
fn depths(k: u32, limit: u32) -> Vec<u32> {
    (0..4)
        .map(|shift| k.saturating_mul(1 << shift))
        .filter(|depth| *depth <= limit)
        .collect()
}

impl CoordinatorServiceImpl {
    /// The live fleet's capabilities, identity and the one host profile
    /// every shard shares.
    async fn optimize_fleet(&self) -> Result<Fleet, Status> {
        if self.clustered_quality_identity().await?.is_some() {
            return Err(Status::failed_precondition(
                "optimize dense policy measures shard providers; a clustered backend serves \
                 exhaustively",
            ));
        }
        let profile = self.dense_fleet_profile().await?;
        let host = profile.host.clone().map_err(|why| {
            Status::failed_precondition(format!(
                "optimize dense policy binds speed evidence to one host profile: {why}"
            ))
        })?;
        let shape = if self.stream_search {
            DenseExecutionShape::Streaming
        } else {
            DenseExecutionShape::Unary
        };
        Ok(Fleet {
            profile,
            host,
            shape,
        })
    }

    /// Measure one k at one precision: the exhaustive truth, then each
    /// technique at each depth against it. `false` once the deadline cut the
    /// sweep short.
    async fn sweep_k(
        &self,
        fleet: &Fleet,
        queries: &[Vec<f32>],
        (k, precision): (u32, DensePrecisionRequest),
        deadline: Instant,
        sweep: &mut Sweep,
    ) -> Result<bool, Status> {
        // A native cell and its truth both run as direct Search plans, an
        // FP32 cell and its truth both as Query plans, so each side of a
        // speed comparison pays the same route.
        let native = request_precision(fleet.profile.caps.native) == precision;
        let truth = Cell {
            k,
            depth: k,
            mode: Mode::Exhaustive,
            precision,
            search: native.then_some(exhaustive_technique(&fleet.profile.caps)),
        };
        let Some(exhaustive) = run(self, queries, truth, deadline).await? else {
            return Ok(false);
        };
        let rows = fleet.profile.identity.corpus_rows;
        let limit = self
            .knobs
            .max_k()
            .min(u32::try_from(rows).unwrap_or(u32::MAX));
        for depth in depths(k, limit) {
            for technique in techniques(&fleet.profile.caps) {
                let cell = Cell {
                    depth,
                    mode: technique.mode,
                    search: native.then_some(technique),
                    ..truth
                };
                let Some(approximate) = run(self, queries, cell, deadline).await? else {
                    return Ok(false);
                };
                let measured = point(&cell, &technique, (&approximate, &exhaustive), fleet);
                sweep.points.push(measured);
                sweep.cells += 1;
            }
        }
        Ok(true)
    }

    /// Measure every cell until the deadline.
    async fn sweep(
        &self,
        fleet: &Fleet,
        queries: &[Vec<f32>],
        ks: &[u32],
        deadline: Instant,
    ) -> Result<Sweep, Status> {
        let mut sweep = Sweep {
            points: Vec::new(),
            cells: 0,
            truncated: false,
        };
        let native = fleet.profile.caps.native;
        for precision in precisions(&fleet.profile.caps) {
            for &k in ks {
                let band = (k, request_precision(precision));
                match self
                    .sweep_k(fleet, queries, band, deadline, &mut sweep)
                    .await
                {
                    Ok(true) => {}
                    Ok(false) => {
                        sweep.truncated = true;
                        return Ok(sweep);
                    }
                    // An FP32 pool on a quantized provider is measured only
                    // where the fleet can certify its FP32 truth.
                    Err(status)
                        if precision != native
                            && status.code() == tonic::Code::FailedPrecondition =>
                    {
                        break
                    }
                    Err(status) => return Err(status),
                }
            }
        }
        Ok(sweep)
    }

    /// The `OptimizeDensePolicy` operation. One sweep runs at a time; the
    /// fleet is read again afterwards, and evidence measured while the
    /// corpus or the hardware changed is discarded, never installed.
    pub(crate) async fn run_optimize_dense_policy(
        &self,
        req: OptimizeDensePolicyRequest,
    ) -> Result<OptimizeDensePolicyResponse, Status> {
        validate(&req)?;
        if req.install && self.dense_execution_policy.path().is_none() {
            return Err(Status::failed_precondition(
                "optimize dense policy: install needs the coordinator's \
                 --dense-execution-policy path",
            ));
        }
        let _sweeping = self.dense_execution_policy.begin_sweep().ok_or_else(|| {
            Status::aborted("optimize dense policy: another sweep is running on this coordinator")
        })?;
        let started = Instant::now();
        let deadline = started + Duration::from_millis(u64::from(req.max_runtime_ms));
        let fleet = self.optimize_fleet().await?;
        if techniques(&fleet.profile.caps).is_empty() {
            return Err(Status::failed_precondition(format!(
                "provider {} serves no approximate technique to measure",
                fleet.profile.caps.provider
            )));
        }
        let dim = fleet.profile.identity.dimensions as usize;
        if dim == 0 || !req.query_vectors.len().is_multiple_of(dim) {
            return Err(refuse(format!(
                "query_vectors holds {} floats, not whole queries of dimension {dim}",
                req.query_vectors.len()
            )));
        }
        let queries: Vec<Vec<f32>> = req.query_vectors.chunks(dim).map(<[f32]>::to_vec).collect();
        let limit = u64::from(self.knobs.max_k()).min(fleet.profile.identity.corpus_rows);
        let ks = requested_ks(&req, limit)?;
        let sweep = self.sweep(&fleet, &queries, &ks, deadline).await?;
        if self.dense_fleet_profile().await? != fleet.profile {
            return Err(Status::aborted(
                "optimize dense policy: the corpus or the fleet changed during the sweep; its \
                 evidence is discarded",
            ));
        }
        self.finish_optimize(req, fleet, sweep, started)
    }

    fn finish_optimize(
        &self,
        req: OptimizeDensePolicyRequest,
        fleet: Fleet,
        sweep: Sweep,
        started: Instant,
    ) -> Result<OptimizeDensePolicyResponse, Status> {
        if sweep.points.is_empty() {
            return Err(Status::deadline_exceeded(
                "optimize dense policy: no cell completed within max_runtime_ms",
            ));
        }
        let identity = fleet.profile.identity;
        let document = DenseExecutionPolicyDocument {
            format_version: crate::dense_policy::FORMAT_VERSION,
            policy_id: req.policy_id,
            embedding_model: req.embedding_model,
            provider_backend: identity.provider_backend,
            scoring_fingerprint: identity.scoring_fingerprint,
            corpus_version: identity.corpus_version,
            corpus_generation: identity.corpus_generation,
            corpus_rows: identity.corpus_rows,
            dimensions: identity.dimensions,
            measured_queries: (req.query_vectors.len() / identity.dimensions as usize) as u32,
            target_recall_ppm: req.target_recall_ppm,
            points: sweep.points,
            hardware_fingerprint: crate::dense_policy::host_fingerprint(&fleet.host),
            host: Some(fleet.host),
        };
        let policy = crate::dense_policy::DenseExecutionPolicy::from_document(document)
            .map_err(Status::internal)?;
        let fingerprint = policy.fingerprint().to_string();
        let document = policy.document().clone();
        if req.install {
            self.dense_execution_policy
                .install(policy)
                .map_err(Status::failed_precondition)?;
        }
        Ok(OptimizeDensePolicyResponse {
            policy: Some(document),
            policy_fingerprint: fingerprint,
            elapsed_ms: started.elapsed().as_millis() as u64,
            cells_measured: sweep.cells,
            truncated: sweep.truncated,
            installed: req.install,
        })
    }
}
