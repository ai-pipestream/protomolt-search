//! Not a test of behavior: how often a `SEEDED_CAP` request runs its main
//! pass a second time while rows are being written, and what that costs
//! beside `LOCAL_ONLY` under the same writes. A writer goes round the shards
//! at a steady rate and appends rows, replaces them (one appended row and
//! one commit that retires an old row), or appends, replaces and deletes in
//! turn; the two modes take turns, query by query. Each `k` gets a new fleet.
//! The shards are on disk, so what is appended goes to a tail beside the
//! sealed graph; a shard in memory would drop its graph at the first append.
//! Prints, per rate, the updates that landed per second, the share of
//! requests that ran again, how long a streamed fan-out took, and the shard
//! parts a request's last pass walked and scanned: a tail is always scanned,
//! and a graph is where rows were deleted and `k` is large for its size. The
//! last line of each `k` is measured with the writer still, over the rows it
//! left. A same-machine comparison, not a fleet measurement.
//! `cargo test --release --test hnsw seeded_update_cost -- --ignored --nocapture --test-threads=1`

use super::*;
use pipestream_search::coordinator::RequestFilters;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::{
    CommitReplacementsRequest, DeleteDocumentsRequest, FloorPruneMode, Replacement,
};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const N_SHARDS: usize = 8;
const ROWS: usize = 100_000;
/// Row ids each shard has to itself; appended rows stay inside them.
const SLOTS: usize = 2 * ROWS;
/// `k`, the queries each mode runs per rate, and whether the shards are told
/// to walk. Left to itself a shard scans once a row is deleted, unless it
/// holds more than `k * 32` rows.
const CASES: [(u32, usize, bool); 3] =
    [(1_000, 150, false), (10_000, 50, false), (10_000, 50, true)];
/// Updates asked for per second, over the whole fleet.
const RATES: [u32; 5] = [0, 10, 100, 400, 0];

#[derive(Clone, Copy, Debug)]
enum Write {
    Append,
    Replace,
    Delete,
}

/// Graph shards on disk under `dir`, their rows sealed.
async fn fleet(corpus: &[f32], dir: &Path) -> Vec<String> {
    let mut addrs = Vec::new();
    for (shard, rows) in corpus.chunks(ROWS * fixtures::DIM).enumerate() {
        let home = dir.join(format!("shard-{shard}"));
        std::fs::create_dir_all(&home).unwrap();
        let config = NodeConfig {
            slot_offset: (shard * SLOTS) as u64,
            ..seeded_changes::config(&home)
        };
        let node = NodeServiceImpl::open(config, None).unwrap();
        let (addr, _) = pipestream_search::harness::serve_node(node).await;
        seeded_changes::configure(&addr).await;
        let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
        for rows in rows.chunks(5_000 * fixtures::DIM) {
            append(&mut client, rows).await;
        }
        client.flush(FlushRequest {}).await.unwrap();
        addrs.push(addr);
    }
    addrs
}

/// Append a short document with its vector for each row of `rows`.
async fn append(client: &mut NodeServiceClient<tonic::transport::Channel>, rows: &[f32]) {
    let document = AddDocumentsRequest {
        text: "row".to_string(),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    let documents = vec![document; rows.len() / fixtures::DIM];
    client
        .add_documents(tokio_stream::iter(documents))
        .await
        .unwrap();
    let vectors = AddVectorsRequest::vectors_only(rows.to_vec(), fixtures::DIM as u32);
    client
        .add_vectors(tokio_stream::iter([vectors]))
        .await
        .unwrap();
}

/// What it writes, turn by turn, and the rows it has written and retired.
struct Writer {
    clients: Vec<NodeServiceClient<tonic::transport::Channel>>,
    turns: &'static [Write],
    updates: u64,
    /// Rows appended to and retired from each shard, oldest first.
    appended: [u64; N_SHARDS],
    retired: [u64; N_SHARDS],
}

impl Writer {
    async fn connect(addrs: &[String], turns: &'static [Write]) -> Self {
        let mut clients = Vec::new();
        for addr in addrs {
            clients.push(NodeServiceClient::connect(addr.clone()).await.unwrap());
        }
        Self {
            clients,
            turns,
            updates: 0,
            appended: [0; N_SHARDS],
            retired: [0; N_SHARDS],
        }
    }

    async fn update(&mut self) {
        let shard = self.updates as usize % N_SHARDS;
        let round = self.updates as usize / N_SHARDS;
        match self.turns[round % self.turns.len()] {
            Write::Append => {
                self.append(shard).await;
            }
            Write::Replace => {
                let new_doc_id = self.append(shard).await;
                let replacement = Replacement {
                    old_doc_id: self.retire(shard),
                    new_doc_id,
                };
                let replacements = CommitReplacementsRequest {
                    replacements: vec![replacement],
                    ..Default::default()
                };
                let client = &mut self.clients[shard];
                client.commit_replacements(replacements).await.unwrap();
            }
            Write::Delete => {
                let doc_ids = vec![self.retire(shard)];
                let client = &mut self.clients[shard];
                client
                    .delete_documents(DeleteDocumentsRequest {
                        doc_ids,
                        ..Default::default()
                    })
                    .await
                    .unwrap();
            }
        }
        self.updates += 1;
    }

    /// Append a row to `shard` and return its id.
    async fn append(&mut self, shard: usize) -> u64 {
        let vector = unit_vectors(1, fixtures::DIM, 0x5EED_AAAA + self.updates);
        append(&mut self.clients[shard], &vector).await;
        self.appended[shard] += 1;
        (shard * SLOTS + ROWS) as u64 + self.appended[shard] - 1
    }

    /// The next of `shard`'s first rows to go.
    fn retire(&mut self, shard: usize) -> u64 {
        self.retired[shard] += 1;
        (shard * SLOTS) as u64 + self.retired[shard] - 1
    }

    /// Update `rate` times a second until `stop`, catching up after a slow
    /// one, and return the updates that landed per second.
    async fn run(&mut self, rate: u32, stop: Arc<AtomicBool>) -> f64 {
        let (started, before) = (Instant::now(), self.updates);
        if rate == 0 {
            return 0.0;
        }
        let mut turns = tokio::time::interval(Duration::from_secs(1) / rate);
        while !stop.load(Ordering::Relaxed) {
            turns.tick().await;
            self.update().await;
        }
        (self.updates - before) as f64 / started.elapsed().as_secs_f64()
    }
}

fn filters((k, _, walk): (u32, usize, bool), mode: FloorPruneMode) -> RequestFilters {
    RequestFilters {
        floor_prune: Some(true),
        floor_k: Some(k),
        floor_prune_mode: mode,
        // Scan at most one row before walking.
        enumerate_max_rows: walk.then_some(1),
        ..Default::default()
    }
}

/// `mean / p50 / p95` of some milliseconds.
fn spread(mut millis: Vec<f64>) -> String {
    millis.sort_by(f64::total_cmp);
    let at = |q: f64| millis[((millis.len() - 1) as f64 * q) as usize];
    let mean = millis.iter().sum::<f64>() / millis.len() as f64;
    format!("{mean:>6.1} / {:>6.1} / {:>6.1}", at(0.5), at(0.95))
}

async fn compare(coordinator: &CoordinatorServiceImpl, case: (u32, usize, bool)) -> String {
    let (k, queries, _) = case;
    let modes = [FloorPruneMode::LocalOnly, FloorPruneMode::SeededCap];
    let mut millis = [Vec::new(), Vec::new()];
    let mut again = 0;
    let mut parts = [(0, 0); 2];
    for q in 0..queries {
        let query = unit_vectors(1, fixtures::DIM, 0x5EED_D00D + q as u64);
        for turn in 0..2 {
            // Each mode goes first every other time.
            let which = (q + turn) % 2;
            let filters = filters(case, modes[which]);
            let started = Instant::now();
            let result = coordinator
                .fanout_stream_search("updates", &query, k, None, &filters)
                .await
                .unwrap();
            millis[which].push(started.elapsed().as_secs_f64() * 1e3);
            again += u32::from(result.seeded_cap_dropped);
            for scan in &result.summaries {
                parts[which].0 += scan.parts_walked;
                parts[which].1 += scan.parts_enumerated;
            }
        }
    }
    let [local, seeded] = millis.map(spread);
    let per_query = |parts: u32| f64::from(parts) / queries as f64;
    let [local_parts, seeded_parts] = parts
        .map(|(walked, scanned)| format!("{:.1}+{:.1}", per_query(walked), per_query(scanned)));
    let share = 100.0 * f64::from(again) / queries as f64;
    format!(
        "ran again {share:>5.1}%  LOCAL_ONLY {local} ms, {local_parts} parts  \
         SEEDED_CAP {seeded} ms, {seeded_parts} parts"
    )
}

async fn measure(writes: &'static [Write]) {
    let corpus = unit_vectors(N_SHARDS * ROWS, fixtures::DIM, 0x5EED_C0DE);
    println!("{N_SHARDS} graph shards of {ROWS} rows; mean / p50 / p95, walked+scanned parts");
    for case in CASES {
        let (k, queries, walk) = case;
        let dir = seeded_changes::dir::tempdir("seeded_update_cost");
        let addrs = fleet(&corpus, &dir).await;
        let mut writer = Writer::connect(&addrs, writes).await;
        println!("-- {writes:?}, k {k}, told to walk: {walk}, {queries} streamed queries a mode");
        for rate in RATES {
            // New connections for each rate: a shard closes one that brought
            // it some thousands of floors for scans it had finished.
            let coordinator = CoordinatorServiceImpl::new(addrs.clone())
                .with_stream_search(true)
                .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
            let stop = Arc::new(AtomicBool::new(false));
            let stopped = Arc::clone(&stop);
            let writing = tokio::spawn(async move {
                let landed = writer.run(rate, stopped).await;
                (writer, landed)
            });
            let line = compare(&coordinator, case).await;
            stop.store(true, Ordering::Relaxed);
            let (back, landed) = writing.await.unwrap();
            writer = back;
            println!("{landed:>6.1} updates/s  {line}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement, run by hand"]
async fn seeded_update_cost_of_appends() {
    measure(&[Write::Append]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement, run by hand"]
async fn seeded_update_cost_of_replacements() {
    measure(&[Write::Replace]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement, run by hand"]
async fn seeded_update_cost_of_mixed_writes() {
    measure(&[Write::Append, Write::Replace, Write::Delete]).await;
}
