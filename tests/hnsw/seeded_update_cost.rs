//! Not a test of behavior: how often a `SEEDED_CAP` request runs its main
//! pass a second time while rows are being written, and what that costs
//! beside `LOCAL_ONLY` under the same writes. A writer goes round the shards
//! at a steady rate and appends rows, replaces them (one appended vector and
//! one commit that retires an old row), or appends, replaces and deletes in
//! turn; the two modes take turns, query by query. Each `k` gets a new fleet.
//! Prints, per rate, the updates that landed per second, the share of
//! requests that ran again, and how long a streamed fan-out took. The last
//! line of each `k` is measured with the writer still, over the rows it left.
//! A same-machine comparison, not a fleet measurement.
//! `cargo test --release --test hnsw seeded_update_cost -- --ignored --nocapture --test-threads=1`

use super::*;
use pipestream_search::coordinator::RequestFilters;
use pipestream_search::pb::{
    CommitReplacementsRequest, DeleteDocumentsRequest, FloorPruneMode, Replacement,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const N_SHARDS: usize = 8;
const ROWS: usize = 25_000;
/// Row ids each shard has to itself; appended rows stay inside them.
const SLOTS: usize = 2 * ROWS;
/// `k`, and the queries each mode runs per rate.
const CASES: [(u32, usize); 2] = [(1_000, 150), (10_000, 50)];
/// Updates asked for per second, over the whole fleet.
const RATES: [u32; 7] = [0, 10, 50, 100, 200, 400, 0];

#[derive(Clone, Copy, Debug)]
enum Write {
    Append,
    Replace,
    Delete,
}

/// Graph shards that took their rows as a writer sends them.
async fn fleet(corpus: &[f32]) -> Vec<String> {
    let mut addrs = Vec::new();
    for (shard, rows) in corpus.chunks(ROWS * fixtures::DIM).enumerate() {
        let config = NodeConfig {
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            slot_offset: (shard * SLOTS) as u64,
            ..Default::default()
        };
        let (addr, _) = start_node(fixtures::graph_index(), config).await;
        let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
        let rows = AddVectorsRequest::vectors_only(rows.to_vec(), fixtures::DIM as u32);
        client
            .add_vectors(tokio_stream::iter([rows]))
            .await
            .unwrap();
        client.flush(FlushRequest {}).await.unwrap();
        addrs.push(addr);
    }
    addrs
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
        let vector = AddVectorsRequest::vectors_only(vector, fixtures::DIM as u32);
        let client = &mut self.clients[shard];
        client
            .add_vectors(tokio_stream::iter([vector]))
            .await
            .unwrap();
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

fn filters(k: u32, mode: FloorPruneMode) -> RequestFilters {
    RequestFilters {
        floor_prune: Some(true),
        floor_k: Some(k),
        floor_prune_mode: mode,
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

async fn compare(coordinator: &CoordinatorServiceImpl, k: u32, queries: usize) -> String {
    let modes = [FloorPruneMode::LocalOnly, FloorPruneMode::SeededCap];
    let mut millis = [Vec::new(), Vec::new()];
    let mut again = 0;
    for q in 0..queries {
        let query = unit_vectors(1, fixtures::DIM, 0x5EED_D00D + q as u64);
        for turn in 0..2 {
            // Each mode goes first every other time.
            let which = (q + turn) % 2;
            let filters = filters(k, modes[which]);
            let started = Instant::now();
            let result = coordinator
                .fanout_stream_search("updates", &query, k, None, &filters)
                .await
                .unwrap();
            millis[which].push(started.elapsed().as_secs_f64() * 1e3);
            again += u32::from(result.seeded_cap_dropped);
        }
    }
    let [local, seeded] = millis.map(spread);
    let share = 100.0 * f64::from(again) / queries as f64;
    format!("ran again {share:>5.1}%  LOCAL_ONLY {local} ms  SEEDED_CAP {seeded} ms")
}

async fn measure(writes: &'static [Write]) {
    let corpus = unit_vectors(N_SHARDS * ROWS, fixtures::DIM, 0x5EED_C0DE);
    println!("{N_SHARDS} graph shards of {ROWS} rows; times are mean / p50 / p95");
    for (k, queries) in CASES {
        let addrs = fleet(&corpus).await;
        let mut writer = Writer::connect(&addrs, writes).await;
        println!("-- {writes:?}, k {k}, {queries} streamed queries a mode");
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
            let line = compare(&coordinator, k, queries).await;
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
