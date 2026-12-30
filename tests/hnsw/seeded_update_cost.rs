//! Not a test of behavior: what a `SEEDED_CAP` request finds and costs beside
//! `LOCAL_ONLY` while rows are being written, for several depths of its seed
//! pass. A writer goes round the shards at a steady rate and replaces rows
//! (one appended row and one commit that retires an old row), or appends,
//! replaces and deletes in turn; the ways to ask take turns, query by query.
//! Each `k` gets a new fleet, and each round its own queries.
//! The shards are on disk, so what is appended goes to a tail beside the
//! sealed graph; a shard in memory would drop its graph at the first append.
//! Shards are told to walk: left to itself, one that lost a row scans unless
//! it holds more than `k * 32`.
//!
//! Prints, per rate, the updates that landed per second, and per way to ask:
//! mean, median and 95th percentile of the time a streamed fan-out took; the
//! share of requests whose main pass ran again under a lower cap and without
//! one, and the mean time of the former; recall; and the shard parts a
//! request's last pass walked and scanned (a tail is always scanned). Recall
//! counts the rows every exact answer given during the line holds: there from
//! before it until after it, and among the best `k` of all the rows that were
//! there at any time of it. A same-machine comparison, not a fleet
//! measurement.
//! `PROFILE_K` measures one `k` (at most 40 queries a round), `PROFILE_RATES`
//! (comma separated) and `PROFILE_ROUNDS` replace the rates and rounds, and
//! `PROFILE_PLANNER=1` lets each shard choose between a walk and a scan.
//! `cargo test --release --test hnsw seeded_update_cost -- --ignored --nocapture --test-threads=1`

use super::*;
use pipestream_search::coordinator::RequestFilters;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::{
    CommitReplacementsRequest, DeleteDocumentsRequest, FloorPruneMode, Replacement,
};
use std::collections::HashSet;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const N_SHARDS: usize = 8;
const ROWS: usize = 100_000;
/// Row ids each shard has to itself; appended rows stay inside them.
const SLOTS: usize = 2 * ROWS;
/// `k`, and the queries each way to ask runs per rate and round.
const CASES: [(u32, usize); 3] = [(100, 100), (1_000, 60), (10_000, 30)];
const ROUNDS: usize = 3;
/// Updates asked for per second, over the whole fleet.
const RATES: [u32; 3] = [0, 100, 400];
/// `LOCAL_ONLY`, and `SEEDED_CAP` with these depths of its seed, in percent.
const WAYS: [Option<u32>; 4] = [None, Some(100), Some(200), Some(400)];

/// Where the vectors lie.
#[derive(Clone, Copy, Debug)]
enum Corpus {
    /// Anywhere on the unit sphere.
    Random,
    /// Around 200 centers.
    Clustered,
}

impl Corpus {
    fn rows(self, n: usize, seed: u64) -> Vec<f32> {
        let mut rows = unit_vectors(n, fixtures::DIM, seed);
        if matches!(self, Self::Random) {
            return rows;
        }
        let centers = unit_vectors(200, fixtures::DIM, 0x5EED_CE47);
        for (i, row) in rows.chunks_mut(fixtures::DIM).enumerate() {
            let center = (seed as usize % 199 + i * 7) % 200;
            let center = &centers[center * fixtures::DIM..][..fixtures::DIM];
            for (x, c) in row.iter_mut().zip(center) {
                *x = 0.8 * *x + c;
            }
            let norm = row.iter().map(|x| x * x).sum::<f32>().sqrt();
            row.iter_mut().for_each(|x| *x /= norm);
        }
        rows
    }
}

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
    let vectors = AddVectorsRequest::vectors_only(
        rows.to_vec(),
        fixtures::DIM as u32,
        pipestream_search::harness::TEST_MODEL,
    );
    client
        .add_vectors(tokio_stream::iter([vectors]))
        .await
        .unwrap();
}

/// What it writes, turn by turn, and the rows it has written and retired.
struct Writer {
    corpus: Corpus,
    clients: Vec<NodeServiceClient<tonic::transport::Channel>>,
    turns: &'static [Write],
    updates: u64,
    /// Rows appended to and retired from each shard, oldest first.
    appended: [u64; N_SHARDS],
    retired: [u64; N_SHARDS],
    /// Every row appended, with its vector, and every row retired.
    rows: Vec<(u64, Vec<f32>)>,
    gone: Vec<u64>,
}

impl Writer {
    async fn connect(addrs: &[String], corpus: Corpus, turns: &'static [Write]) -> Self {
        let mut clients = Vec::new();
        for addr in addrs {
            clients.push(NodeServiceClient::connect(addr.clone()).await.unwrap());
        }
        Self {
            corpus,
            clients,
            turns,
            updates: 0,
            appended: [0; N_SHARDS],
            retired: [0; N_SHARDS],
            rows: Vec::new(),
            gone: Vec::new(),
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
        let vector = self.corpus.rows(1, 0x5EED_AAAA + self.updates);
        append(&mut self.clients[shard], &vector).await;
        self.appended[shard] += 1;
        let id = (shard * SLOTS + ROWS) as u64 + self.appended[shard] - 1;
        self.rows.push((id, vector));
        id
    }

    /// The next of `shard`'s first rows to go.
    fn retire(&mut self, shard: usize) -> u64 {
        self.retired[shard] += 1;
        let id = (shard * SLOTS) as u64 + self.retired[shard] - 1;
        self.gone.push(id);
        id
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

/// The rows every exact answer to `query` holds that is given after the
/// writer had appended and retired `before` rows and until now.
fn sure(
    corpus: &[f32],
    writer: &Writer,
    before: (usize, usize),
    (k, query): (u32, &[f32]),
) -> Vec<u64> {
    let score = |row: &[f32]| row.iter().zip(query).map(|(a, b)| a * b).sum::<f32>();
    let ids = |ids: &[u64]| ids.iter().copied().collect::<HashSet<u64>>();
    let (long_gone, gone) = (ids(&writer.gone[..before.1]), ids(&writer.gone));
    let late: HashSet<u64> = writer.rows[before.0..].iter().map(|row| row.0).collect();
    let first = corpus.chunks(fixtures::DIM).enumerate();
    let first = first.map(|(i, row)| ((i / ROWS * SLOTS + i % ROWS) as u64, score(row)));
    let added = writer.rows.iter().map(|(id, row)| (*id, score(row)));
    let mut all: Vec<_> = first
        .chain(added)
        .filter(|(id, _)| !long_gone.contains(id))
        .collect();
    all.select_nth_unstable_by(k as usize - 1, |a, b| b.1.total_cmp(&a.1));
    all.truncate(k as usize);
    let stayed = all.into_iter().map(|(id, _)| id);
    stayed
        .filter(|id| !gone.contains(id) && !late.contains(id))
        .collect()
}

fn filters(k: u32, seed_depth_percent: Option<u32>) -> RequestFilters {
    let mode = match seed_depth_percent {
        Some(_) => FloorPruneMode::SeededCap,
        None => FloorPruneMode::LocalOnly,
    };
    RequestFilters {
        floor_prune: Some(true),
        floor_k: Some(k),
        floor_prune_mode: mode,
        seed_depth_percent,
        // Scan at most one row before walking, unless PROFILE_PLANNER=1
        // leaves the choice to the shard.
        enumerate_max_rows: (std::env::var("PROFILE_PLANNER").as_deref() != Ok("1")).then_some(1),
        ..Default::default()
    }
}

/// What one way to ask came to at one rate.
#[derive(Default)]
struct Asked {
    millis: Vec<f64>,
    lowered: Vec<f64>,
    dropped: u32,
    parts: (u32, u32),
    found: Vec<HashSet<u64>>,
}

impl Asked {
    fn line(mut self, way: Option<u32>, sure: &[Vec<u64>]) -> String {
        self.millis.sort_by(f64::total_cmp);
        let queries = sure.len() as f64;
        let at = |q: f64| self.millis[((self.millis.len() - 1) as f64 * q) as usize];
        let mean = |millis: &[f64]| millis.iter().sum::<f64>() / millis.len().max(1) as f64;
        let recall = self.found.iter().zip(sure).map(|(found, sure)| {
            let held = sure.iter().filter(|id| found.contains(id)).count();
            held as f64 / sure.len() as f64
        });
        let name = way.map_or("LOCAL_ONLY".to_string(), |percent| {
            format!("SEEDED_CAP {percent}%")
        });
        format!(
            "  {name:<16} {:>6.1} / {:>6.1} / {:>6.1} ms  lowered {:>4.1}% ({:.1} ms)  \
             dropped {:>4.1}%  recall {:.4}  parts {:.1}+{:.1}",
            mean(&self.millis),
            at(0.5),
            at(0.95),
            100.0 * self.lowered.len() as f64 / queries,
            mean(&self.lowered),
            100.0 * f64::from(self.dropped) / queries,
            recall.sum::<f64>() / queries,
            f64::from(self.parts.0) / queries,
            f64::from(self.parts.1) / queries,
        )
    }
}

/// Ask every query each way, each way going first in turn.
async fn ask_all(
    coordinator: &CoordinatorServiceImpl,
    k: u32,
    queries: &[Vec<f32>],
) -> [Asked; WAYS.len()] {
    let mut asked: [Asked; WAYS.len()] = Default::default();
    for (q, query) in queries.iter().enumerate() {
        for turn in 0..WAYS.len() {
            let way = (q + turn) % WAYS.len();
            let filters = filters(k, WAYS[way]);
            let started = Instant::now();
            let result = coordinator
                .fanout_stream_search("updates", query, k, None, &filters)
                .await
                .unwrap();
            let millis = started.elapsed().as_secs_f64() * 1e3;
            let asked = &mut asked[way];
            asked.millis.push(millis);
            if result.seeded_cap_lowered {
                asked.lowered.push(millis);
            }
            asked.dropped += u32::from(result.seeded_cap_dropped);
            for scan in &result.summaries {
                asked.parts.0 += scan.parts_walked;
                asked.parts.1 += scan.parts_enumerated;
            }
            let ids = result.hits.iter().map(|hit| hit.vector_id);
            asked.found.push(ids.collect());
        }
    }
    asked
}

async fn measure(kind: Corpus, writes: &'static [Write]) {
    let corpus = kind.rows(N_SHARDS * ROWS, 0x5EED_C0DE);
    println!("{N_SHARDS} graph shards of {ROWS} {kind:?} rows; mean / p50 / p95");
    let only_k: Option<u32> = std::env::var("PROFILE_K").ok().map(|k| k.parse().unwrap());
    let rates: Vec<u32> = std::env::var("PROFILE_RATES").map_or(RATES.to_vec(), |r| {
        r.split(',').map(|x| x.parse().unwrap()).collect()
    });
    let rounds: usize = std::env::var("PROFILE_ROUNDS").map_or(ROUNDS, |r| r.parse().unwrap());
    let cases = CASES.into_iter().map(|(k, q)| match only_k {
        Some(only) => (only, q.min(40)),
        None => (k, q),
    });
    let cases: Vec<_> = if only_k.is_some() {
        cases.take(1).collect()
    } else {
        cases.collect()
    };
    for (k, queries) in cases {
        let dir = seeded_changes::dir::tempdir("seeded_update_cost");
        let addrs = fleet(&corpus, &dir).await;
        let mut writer = Writer::connect(&addrs, kind, writes).await;
        for round in 0..rounds {
            let seeds = (round * 1_000..).take(queries);
            let queries: Vec<_> = seeds
                .map(|q| kind.rows(1, 0x5EED_D00D + q as u64))
                .collect();
            for &rate in &rates {
                // New connections for each rate: a shard closes one that
                // brought it some thousands of floors for finished scans.
                let coordinator = CoordinatorServiceImpl::new(addrs.clone())
                    .with_stream_search(true)
                    .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
                let before = (writer.rows.len(), writer.gone.len());
                let stop = Arc::new(AtomicBool::new(false));
                let stopped = Arc::clone(&stop);
                let writing = tokio::spawn(async move {
                    let landed = writer.run(rate, stopped).await;
                    (writer, landed)
                });
                let asked = ask_all(&coordinator, k, &queries).await;
                stop.store(true, Ordering::Relaxed);
                let (back, landed) = writing.await.unwrap();
                writer = back;
                let sure: Vec<_> = queries
                    .iter()
                    .map(|query| sure(&corpus, &writer, before, (k, query)))
                    .collect();
                println!("k {k}, {writes:?}, round {round}, {landed:.1} updates/s");
                for (way, asked) in WAYS.into_iter().zip(asked) {
                    println!("{}", asked.line(way, &sure));
                }
            }
        }
    }
}

const MIXED: &[Write] = &[Write::Append, Write::Replace, Write::Delete];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement, run by hand"]
async fn seeded_update_cost_of_replacements() {
    measure(Corpus::Random, &[Write::Replace]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement, run by hand"]
async fn seeded_update_cost_of_replacements_in_clusters() {
    measure(Corpus::Clustered, &[Write::Replace]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement, run by hand"]
async fn seeded_update_cost_of_mixed_writes() {
    measure(Corpus::Random, MIXED).await;
}
