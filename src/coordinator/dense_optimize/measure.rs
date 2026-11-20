//! Timing one technique over the sample queries through the routes
//! requests take, each side of a comparison on the same one and each as a
//! resolved plan whose evidence is checked. Native cells and their truth run
//! as direct Search plans at the cell's depth, the depth a qualified AUTO
//! plan later walks, and the truth must show every consulted shard
//! unwalked (pinned enumeration is also verified by its plan). FP32 cells
//! and their truth run as Query plans, and the truth's receipt must certify
//! exhaustive coverage.

use std::time::{Duration, Instant};

use tonic::{Request, Status};

use crate::coordinator::CoordinatorServiceImpl;
use crate::pb::search_service_server::SearchService;
use crate::pb::{
    search_query, selection_query, DenseCoverage, DenseExecutionMode as Mode,
    DenseExecutionOutcome, DensePrecisionRequest, DenseQuery, QueryRequest, SearchQuery,
    SearchRequest, SelectionQuery,
};

/// The technique one cell measures and the controls its point records.
#[derive(Debug, Clone, Copy)]
pub(super) struct Technique {
    pub(super) mode: Mode,
    pub(super) technique: crate::pb::DenseTechnique,
    pub(super) strategy: crate::pb::DenseFilterStrategy,
    pub(super) patience: Option<(u32, u32)>,
}

/// One measured cell: `k`, the candidate depth, the mode and the output
/// precision, and for a native approximate cell the technique whose
/// controls the direct Search names.
#[derive(Debug, Clone, Copy)]
pub(super) struct Cell {
    pub(super) k: u32,
    pub(super) depth: u32,
    pub(super) mode: Mode,
    pub(super) precision: DensePrecisionRequest,
    pub(super) search: Option<Technique>,
}

/// Per-query top-`k` ids and latencies of one technique at one depth.
pub(super) struct Run {
    pub(super) ids: Vec<Vec<u64>>,
    pub(super) latencies: Vec<Duration>,
}

impl Run {
    /// Lower-median and 99th-percentile latency in microseconds (at least 1)
    /// and queries per second over the run.
    pub(super) fn latency(&self) -> (u32, u32, f64) {
        let mut micros: Vec<u32> = self
            .latencies
            .iter()
            .map(|d| u32::try_from(d.as_micros()).unwrap_or(u32::MAX).max(1))
            .collect();
        micros.sort_unstable();
        let n = micros.len();
        let p50 = micros[(n - 1) / 2];
        let p99 = micros[(n * 99).div_ceil(100).saturating_sub(1).min(n - 1)];
        let total: f64 = self.latencies.iter().map(Duration::as_secs_f64).sum();
        let qps = if total > 0.0 { n as f64 / total } else { 0.0 };
        (p50, p99, qps)
    }

    /// The worst query's recall of `truth` at `k`, in parts per million.
    pub(super) fn min_recall_ppm(&self, truth: &Run, k: usize) -> u32 {
        self.ids
            .iter()
            .zip(&truth.ids)
            .map(|(got, want)| {
                let want = &want[..want.len().min(k)];
                if want.is_empty() {
                    return 1_000_000;
                }
                let hits = got.iter().take(k).filter(|id| want.contains(id)).count();
                (hits as u64 * 1_000_000 / want.len() as u64) as u32
            })
            .min()
            .unwrap_or(0)
    }
}

fn cell_request(cell: &Cell, vector: &[f32]) -> QueryRequest {
    let truth = cell.mode == Mode::Exhaustive;
    QueryRequest {
        k: cell.k,
        selection_k: if truth { 0 } else { cell.depth },
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Search(SearchQuery {
                id: "dense".into(),
                query: Some(search_query::Query::Dense(DenseQuery::planned(
                    vector.to_vec(),
                    cell.mode,
                    cell.precision,
                ))),
            })),
        }),
        ..Default::default()
    }
}

/// The receipt must prove the cell ran as measured: the truth certifies
/// exhaustive coverage, an approximate cell ran its own mode with no
/// fallback.
fn check_receipt(cell: &Cell, outcome: Option<&DenseExecutionOutcome>) -> Result<(), Status> {
    let outcome = outcome
        .ok_or_else(|| Status::internal("optimize dense policy: a cell returned no receipt"))?;
    let measured = if cell.mode == Mode::Exhaustive {
        outcome.coverage == DenseCoverage::ExhaustiveCertified as i32
    } else {
        outcome.resolved_mode == cell.mode as i32 && outcome.fallback_reason.is_empty()
    };
    if measured {
        return Ok(());
    }
    Err(Status::failed_precondition(format!(
        "optimize dense policy: the {} cell k={} depth={} did not run as measured \
         (resolved {}, coverage {}, fallback {:?})",
        cell.mode.as_str_name(),
        cell.k,
        cell.depth,
        outcome.resolved_mode,
        outcome.coverage,
        outcome.fallback_reason
    )))
}

fn search_request(cell: &Cell, technique: &Technique, vector: &[f32]) -> SearchRequest {
    SearchRequest {
        k: cell.depth,
        vector: vector.to_vec(),
        filter_strategy: technique.strategy as i32,
        enumerate_all: technique.technique == crate::pb::DenseTechnique::Fp32Scan,
        staged_selection: technique.technique == crate::pb::DenseTechnique::BitplaneStaged,
        patience_saturation_ppm: technique.patience.map(|(ppm, _)| ppm),
        patience_hops: technique.patience.map(|(_, hops)| hops),
        report_dense_evidence: true,
        ..Default::default()
    }
}

/// A direct Search truth must prove its coverage shard by shard: pinned
/// enumeration is verified by its plan, and a provider's own scan must show
/// every consulted shard unwalked.
fn check_search_truth(cell: &Cell, response: &crate::pb::SearchResponse) -> Result<(), Status> {
    let evidence = response.dense_evidence.unwrap_or_default();
    if cell.mode != Mode::Exhaustive || evidence.shards_unwalked == evidence.shards_consulted {
        return Ok(());
    }
    Err(Status::failed_precondition(format!(
        "optimize dense policy: the exhaustive truth k={} was not unwalked on every shard \
         ({} of {})",
        cell.k, evidence.shards_unwalked, evidence.shards_consulted
    )))
}

/// One sample query of one cell: its top-`k` ids, the receipt checked.
async fn one(
    coordinator: &CoordinatorServiceImpl,
    cell: &Cell,
    vector: &[f32],
) -> Result<Vec<u64>, Status> {
    let k = cell.k as usize;
    if let Some(technique) = &cell.search {
        let request = Request::new(search_request(cell, technique, vector));
        let response = SearchService::search(coordinator, request)
            .await?
            .into_inner();
        check_search_truth(cell, &response)?;
        return Ok(response
            .hits
            .iter()
            .take(k)
            .map(|hit| hit.vector_id)
            .collect());
    }
    let request = Request::new(cell_request(cell, vector));
    let response = SearchService::query(coordinator, request)
        .await?
        .into_inner();
    check_receipt(cell, response.dense_execution.as_ref())?;
    Ok(response.hits.iter().take(k).map(|hit| hit.doc_id).collect())
}

/// Run every sample query of one cell, each bounded by the sweep's
/// deadline. `None` when the deadline passed before the cell finished.
pub(super) async fn run(
    coordinator: &CoordinatorServiceImpl,
    queries: &[Vec<f32>],
    cell: Cell,
    deadline: Instant,
) -> Result<Option<Run>, Status> {
    let mut out = Run {
        ids: Vec::with_capacity(queries.len()),
        latencies: Vec::with_capacity(queries.len()),
    };
    for vector in queries {
        let started = Instant::now();
        let bounded = tokio::time::timeout_at(deadline.into(), one(coordinator, &cell, vector));
        let Ok(ids) = bounded.await else {
            return Ok(None);
        };
        out.ids.push(ids?);
        out.latencies.push(started.elapsed());
    }
    Ok(Some(out))
}
