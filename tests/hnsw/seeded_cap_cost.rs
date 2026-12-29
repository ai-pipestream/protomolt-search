//! Not a test of behavior: what a slow shard costs a graph fan-out under
//! each floor mode, and what the seeded cap costs when no shard is slow.
//! Shard 3 runs `SLOWDOWN` times slower than the others: after each piece
//! of its work it sleeps for `SLOWDOWN - 1` times as long as the work took,
//! on the unary walk and between the streamed walk's polls alike. Prints,
//! per case, recall against the exact top k, the slow shard's and the whole
//! fleet's rows scanned per query, and how long a fan-out took. A same-machine
//! comparison, not a fleet measurement.
//! `cargo test --release --test hnsw seeded_cap_cost -- --ignored --nocapture --test-threads=1`

use super::*;
use pipestream_search::coordinator::RequestFilters;
use pipestream_search::pb::FloorPruneMode;
use pipestream_search::vector::{
    VectorBackendConfig, VectorBackendDescriptor, VectorError, VectorProvider, VectorSearchOptions,
    VectorSearchResults, VectorStreamBatch, VectorStreamControl, VectorStreamSummary,
};
use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const N_SHARDS: usize = 8;
const ROWS: usize = 25_000;
const QUERIES: usize = 24;
const SLOW_SHARD: usize = 3;
const SLOWDOWN: u32 = 8;
const KS: [u32; 2] = [1_000, 10_000];

/// The slowdown factor a [`Slowed`] shard applies; 1 runs at full speed.
type Factor = Arc<AtomicU32>;

struct Slowed {
    inner: VectorIndex,
    factor: Factor,
}

impl Slowed {
    /// Sleep `factor - 1` times `worked`.
    fn owe(&self, worked: Duration) -> Duration {
        worked * self.factor.load(Ordering::Relaxed).saturating_sub(1)
    }
}

impl VectorProvider for Slowed {
    fn descriptor(&self) -> VectorBackendDescriptor {
        self.inner.descriptor()
    }
    fn backend_config(&self) -> Result<VectorBackendConfig, VectorError> {
        self.inner.backend_config()
    }
    fn len(&self) -> usize {
        self.inner.len()
    }
    fn dimension(&self) -> Option<usize> {
        self.inner.dim_opt()
    }
    fn add(&mut self, vectors: &[f32], dimension: usize) -> Result<(), VectorError> {
        self.inner.add(vectors, dimension)
    }
    fn prepare(&mut self) -> Result<(), VectorError> {
        self.inner.prepare()
    }
    fn write(&self, path: &Path) -> Result<(), VectorError> {
        self.inner.write(path)
    }
    fn is_graph_linked(&self) -> bool {
        self.inner.is_graph_linked()
    }
    fn row_transcripts(
        &self,
        rows: std::ops::Range<usize>,
        sink: &mut dyn FnMut(usize, &[u8]),
    ) -> Result<(), VectorError> {
        self.inner.row_transcripts(rows, sink)
    }
    fn search(
        &self,
        queries: &[f32],
        k: usize,
        options: VectorSearchOptions<'_>,
    ) -> Result<VectorSearchResults, VectorError> {
        let started = Instant::now();
        let result = self.inner.try_search(queries, k, options);
        std::thread::sleep(self.owe(started.elapsed()));
        result
    }
    fn search_streaming_controlled(
        &self,
        queries: &[f32],
        options: VectorSearchOptions<'_>,
        sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Result<VectorStreamSummary, VectorError> {
        let mut since = Instant::now();
        let mut debt = Duration::ZERO;
        let mut slowed = || {
            debt += self.owe(since.elapsed());
            if debt >= Duration::from_micros(200) {
                std::thread::sleep(debt);
                debt = Duration::ZERO;
            }
            since = Instant::now();
            control()
        };
        let summary =
            self.inner
                .try_search_streaming_controlled(queries, options, sink, &mut slowed);
        std::thread::sleep(debt + self.owe(since.elapsed()));
        summary
    }
}

async fn fleet(corpus: &[f32], factor: &Factor) -> Vec<String> {
    let dim = fixtures::DIM;
    let mut addrs = Vec::new();
    for shard in 0..N_SHARDS {
        let mut index = fixtures::graph_index();
        index
            .add(&corpus[shard * ROWS * dim..(shard + 1) * ROWS * dim], dim)
            .unwrap();
        index.prepare().unwrap();
        let index = if shard == SLOW_SHARD {
            let factor = Arc::clone(factor);
            VectorIndex::from_provider(Slowed {
                inner: index,
                factor,
            })
        } else {
            index
        };
        let config = NodeConfig {
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            slot_offset: (shard * ROWS) as u64,
            ..Default::default()
        };
        addrs.push(start_node(index, config).await.0);
    }
    addrs
}

#[derive(Default)]
struct Case {
    millis: Vec<f64>,
    recall: f64,
    slow_scanned: u64,
    scanned: u64,
}

impl Case {
    fn line(&mut self, label: &str) -> String {
        self.millis.sort_by(f64::total_cmp);
        let at = |q: f64| self.millis[((self.millis.len() - 1) as f64 * q) as usize];
        let n = self.millis.len() as f64;
        format!(
            "{label:<44} recall {:.4}  slow shard scanned {:>8.0}  all scanned {:>9.0}  \
             p50 {:>7.1} ms  p95 {:>7.1} ms",
            self.recall / n,
            self.slow_scanned as f64 / n,
            self.scanned as f64 / n,
            at(0.5),
            at(0.95)
        )
    }
}

fn filters(k: u32, mode: Option<FloorPruneMode>) -> RequestFilters {
    RequestFilters {
        floor_prune: Some(mode.is_some()),
        floor_k: Some(k),
        floor_prune_mode: mode.unwrap_or(FloorPruneMode::Unspecified),
        ..Default::default()
    }
}

async fn run(
    coordinator: &CoordinatorServiceImpl,
    corpus: &[f32],
    k: u32,
    filters: &RequestFilters,
) -> Case {
    let mut case = Case::default();
    for q in 0..QUERIES {
        let query = unit_vectors(1, fixtures::DIM, 0x5EED_C057 + q as u64);
        let exact: std::collections::HashSet<u64> = fixtures::fp32_top(corpus, &query, k as usize)
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        let started = Instant::now();
        let result = coordinator
            .fanout_stream_search(&format!("cost-{q}"), &query, k, None, filters)
            .await
            .unwrap();
        case.millis.push(started.elapsed().as_secs_f64() * 1e3);
        let found = result
            .hits
            .iter()
            .filter(|h| exact.contains(&h.vector_id))
            .count();
        case.recall += found as f64 / f64::from(k);
        case.slow_scanned += result.summaries[SLOW_SHARD].blocks_scanned;
        case.scanned += result
            .summaries
            .iter()
            .map(|s| s.blocks_scanned)
            .sum::<u64>();
    }
    case
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement, run by hand"]
async fn seeded_cap_cost() {
    let corpus = unit_vectors(N_SHARDS * ROWS, fixtures::DIM, 0x5EED_C0DE);
    let factor = Factor::new(AtomicU32::new(1));
    let addrs = fleet(&corpus, &factor).await;
    let coordinator = CoordinatorServiceImpl::new(addrs)
        .with_stream_search(true)
        .with_stream_hnsw(true)
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
    println!("{N_SHARDS} graph shards of {ROWS} rows, {QUERIES} streamed queries a case");
    let modes = [
        ("no floor pruning", None),
        ("floor pruning, LOCAL_ONLY", Some(FloorPruneMode::LocalOnly)),
        ("floor pruning, SEEDED_CAP", Some(FloorPruneMode::SeededCap)),
    ];
    for k in KS {
        for slowdown in [1, SLOWDOWN] {
            factor.store(slowdown, Ordering::Relaxed);
            println!("-- k {k}, shard {SLOW_SHARD} slowed {slowdown}x");
            for (label, mode) in modes {
                let mut case = run(&coordinator, &corpus, k, &filters(k, mode)).await;
                println!("{}", case.line(label));
            }
        }
    }
}
