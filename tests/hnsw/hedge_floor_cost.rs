//! Not a test of behavior: what a winning hedge costs on graph shards.
//! Shard 1's primary is slow before its walk or after it, when its floor
//! is already out; its replica holds the same rows. Prints, per case, the
//! hedges fired and won, the passes dropped under the other copy's floor,
//! the walks of the standing passes that ended on patience or at the
//! floor, and how long a fan-out took.
//! `cargo test --test hnsw hedge_floor_cost -- --ignored --nocapture --test-threads=1`

use super::*;
use common::faulty_node::{serve_faulty, Faults};
use pipestream_search::coordinator::{FanoutLimits, FanoutResult, RequestFilters};
use pipestream_search::node::NodeServiceImpl;
use std::time::{Duration, Instant};

const N_SHARDS: usize = 3;
const QUERIES: usize = 40;
const HEDGE: Duration = Duration::from_millis(20);
const SLOW: Duration = Duration::from_millis(200);

/// Rows a shard and the rows a query keeps.
const SCALES: [(usize, u32); 2] = [(4_000, 10), (20_000, 100)];

fn shard_index(corpus: &[f32], rows: usize, shard: usize) -> VectorIndex {
    let mut index = fixtures::graph_index();
    let dim = fixtures::DIM;
    index
        .add(&corpus[shard * rows * dim..(shard + 1) * rows * dim], dim)
        .unwrap();
    index.prepare().unwrap();
    index
}

fn at(rows: usize, shard: usize) -> NodeConfig {
    NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        slot_offset: (shard * rows) as u64,
        ..Default::default()
    }
}

/// Three graph shards; shard 1's primary answers through `faults` and its
/// replica holds the same rows. The addresses, and the replica's.
async fn fleet(rows: usize, faults: &Faults) -> (Vec<String>, String) {
    let corpus = unit_vectors(N_SHARDS * rows, fixtures::DIM, 0x4ED6_C057);
    let mut addrs = Vec::new();
    for shard in 0..N_SHARDS {
        let index = shard_index(&corpus, rows, shard);
        let addr = if shard == 1 {
            let node = NodeServiceImpl::new(Some(index), at(rows, shard));
            serve_faulty(node, faults.clone()).await.0
        } else {
            start_node(index, at(rows, shard)).await.0
        };
        addrs.push(addr);
    }
    let replica = start_node(shard_index(&corpus, rows, 1), at(rows, 1))
        .await
        .0;
    (addrs, replica)
}

/// One case's sums over its queries and its fan-out times.
#[derive(Default)]
struct Case {
    hedges: u64,
    wins: u64,
    dropped: u64,
    other_copy: u64,
    stopped_walks: u64,
    millis: Vec<f64>,
}

impl Case {
    fn add(&mut self, result: &FanoutResult, millis: f64) {
        self.hedges += result.hedges_fired;
        self.wins += result.hedge_wins;
        self.dropped += result.passes_dropped;
        self.other_copy += result.passes_dropped_other_copy;
        let stopped = |stats: &&_| {
            let stats: &pipestream_search::pb::ShardScanStats = stats;
            stats.patience_stopped > 0 || stats.floor_pruned > 0
        };
        let walks = result.shard_stats.iter().flatten().filter(stopped);
        self.stopped_walks += walks.count() as u64;
        self.millis.push(millis);
    }

    fn line(&mut self, label: &str) -> String {
        self.millis.sort_by(f64::total_cmp);
        let at = |q: f64| self.millis[((self.millis.len() - 1) as f64 * q) as usize];
        format!(
            "{label:<32} hedges {:>3} won {:>3} dropped {:>3} (other copy {:>3}) \
             stopped walks {:>3}  p50 {:>6.1} ms  p95 {:>6.1} ms  max {:>6.1} ms",
            self.hedges,
            self.wins,
            self.dropped,
            self.other_copy,
            self.stopped_walks,
            at(0.5),
            at(0.95),
            at(1.0)
        )
    }
}

async fn run(coordinator: &CoordinatorServiceImpl, k: u32, filters: &RequestFilters) -> Case {
    let mut case = Case::default();
    for q in 0..QUERIES {
        let query = unit_vectors(1, fixtures::DIM, 0x4ED6_F000 + q as u64);
        let started = Instant::now();
        let result = coordinator
            .fanout_search(&format!("cost-{q}"), &query, k, false, filters)
            .await
            .expect("every shard answers through one copy or the other");
        case.add(&result, started.elapsed().as_secs_f64() * 1e3);
    }
    case
}

/// The walks measured: BALANCED's and FAST's graph controls, each with and
/// without floor pruning.
fn walks() -> Vec<(&'static str, RequestFilters)> {
    let walk = |patience: bool, floor_prune: bool| RequestFilters {
        patience_saturation_ppm: patience.then_some(990_000),
        patience_hops: patience.then_some(15),
        floor_prune: Some(floor_prune),
        ..Default::default()
    };
    vec![
        ("no patience, no floor pruning", walk(false, false)),
        ("no patience, floor pruning", walk(false, true)),
        ("FAST patience, no floor pruning", walk(true, false)),
        ("FAST patience, floor pruning", walk(true, true)),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement, run by hand"]
async fn hedge_floor_cost() {
    println!("{N_SHARDS} graph shards, {QUERIES} queries a case, hedge after {HEDGE:?}");
    println!("a slow primary takes {SLOW:?} more, before its walk or after it");
    for (rows, k) in SCALES {
        let faults = Faults::default();
        let (addrs, replica) = fleet(rows, &faults).await;
        let with_hedge = |hedge_delay| {
            CoordinatorServiceImpl::new(addrs.clone())
                .with_replicas(vec![None, Some(replica.clone()), None])
                .with_limits(FanoutLimits {
                    shard_timeout: Duration::from_secs(30),
                    hedge_delay,
                    ..Default::default()
                })
                .with_vector_field("vector", pipestream_search::harness::TEST_MODEL)
        };
        for (walk, filters) in walks() {
            println!("-- {rows} rows a shard, k {k}, {walk}");
            faults.slow_start("SearchShard", SLOW);
            let mut case = run(&with_hedge(Some(HEDGE)), k, &filters).await;
            println!("{}", case.line("slow before its walk, hedged"));
            faults.slow_answer("SearchShard", SLOW);
            let mut case = run(&with_hedge(None), k, &filters).await;
            println!("{}", case.line("slow after its walk, no hedge"));
            let mut case = run(&with_hedge(Some(HEDGE)), k, &filters).await;
            println!("{}", case.line("slow after its walk, hedged"));
            faults.heal();
        }
    }
}
