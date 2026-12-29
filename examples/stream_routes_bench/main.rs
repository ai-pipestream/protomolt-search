//! Time every search route that can stream against the same route with one
//! answer per shard, on one host: a full vector scan, an HNSW walk, BM25,
//! and the RRF and blend hybrids.
//!
//! Each shard is a process of its own. Every query runs on both arms, one
//! right after the other and in turns first, and the two answers are
//! compared row by row and score bit by score bit. An answer that differs is
//! counted in the table, never dropped.
//!
//! The run is repeated with one slow shard, slow in two ways:
//!
//! - `far`: every byte and floor datagram to and from it takes `--far-ms`.
//! - `busy`: its process gets one millisecond in four.
//!
//! ```text
//! cargo run --release --example stream_routes_bench -- \
//!     --shards=4 --rows-per-shard=100000 --dim=256 --queries=64 \
//!     --k=100,1000,10000 --far-ms=10 --backends=full-scan,hnsw --store=disk
//! ```
//!
//! `--store=disk` serves segments flushed to disk, whose BM25 skips by
//! block bounds; `--store=memory` serves rows that no flush has sealed yet.
//! `--over=relay` asks a relay over the shards instead, placed so that the
//! first half of them holds the low values of a column, with a filter on the
//! high ones: those shards have nothing to scan. `--routes=BM25` and `--slow=far` leave out the other rows. The streamed
//! arm is a streaming coordinator as it is by default, which asks for one
//! answer where a shard walks a graph; `--stream-hnsw=true` streams walks.

mod placed;
mod shard;
mod slow;

use std::time::{Duration, Instant};

use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::coordinator::{CoordinatorServiceImpl, STREAM_HNSW_BY_DEFAULT};
use pipestream_search::harness::{unit_vectors, TEST_MODEL};
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    Bm25SearchRequest, FusionMode, HybridLegOptions, HybridSearchRequest, SearchRequest,
};
use tonic::Request;

use shard::{Backend, ShardProcess};
use slow::{Busy, FarLink};

struct Args {
    shards: usize,
    rows_per_shard: usize,
    dim: usize,
    queries: usize,
    ks: Vec<u32>,
    far: Duration,
    backends: Vec<Backend>,
    /// Whether the shards serve rows they have flushed to disk.
    on_disk: bool,
    /// Names from [`ROUTES`], or none for all of them.
    routes: Vec<String>,
    /// Names from [`SLOW`], or none for all of them.
    slow: Vec<String>,
    /// Whether a relay stands before the shards, and a filter rules out half.
    over_relay: bool,
    /// Whether the streamed arm streams graph walks.
    stream_hnsw: bool,
}

/// Which shard is slow: none, the last one's link, or the last one itself.
const SLOW: [&str; 3] = ["none", "far", "busy"];

pub fn value<'a>(args: &'a [String], name: &str) -> Result<&'a str, String> {
    let prefix = format!("--{name}=");
    args.iter()
        .find_map(|arg| arg.strip_prefix(prefix.as_str()))
        .ok_or_else(|| format!("--{name} is required"))
}

pub fn number(raw: &str, name: &str) -> Result<usize, String> {
    match raw.parse() {
        Ok(0) => Err(format!("--{name} must be positive")),
        Ok(n) => Ok(n),
        Err(e) => Err(format!("--{name}={raw}: {e}")),
    }
}

/// The comma-separated names of `--name`, all among `known`.
fn chosen(args: &[String], name: &str, known: &[&str]) -> Result<Vec<String>, String> {
    let prefix = format!("--{name}=");
    let Some(raw) = args.iter().find_map(|arg| arg.strip_prefix(&prefix)) else {
        return Ok(Vec::new());
    };
    raw.split(',')
        .map(|one| match known.contains(&one) {
            true => Ok(one.to_string()),
            false => Err(format!("--{name}={one}: want one of {known:?}")),
        })
        .collect()
}

fn parse(args: &[String]) -> Result<Args, String> {
    let size = |name| number(value(args, name)?, name);
    let ks = value(args, "k")?.split(',');
    Ok(Args {
        shards: size("shards")?,
        rows_per_shard: size("rows-per-shard")?,
        dim: size("dim")?,
        queries: size("queries")?,
        ks: ks
            .map(|k| number(k, "k").map(|k| k as u32))
            .collect::<Result<_, _>>()?,
        far: Duration::from_millis(size("far-ms")? as u64),
        backends: value(args, "backends")?
            .split(',')
            .map(Backend::named)
            .collect::<Result<_, _>>()?,
        on_disk: match value(args, "store")? {
            "disk" => true,
            "memory" => false,
            other => return Err(format!("--store={other}: want disk or memory")),
        },
        routes: chosen(args, "routes", &ROUTES.map(|(name, _)| name))?,
        slow: chosen(args, "slow", &SLOW)?,
        over_relay: match value(args, "over") {
            Ok("relay") => true,
            Ok(other) => return Err(format!("--over={other}: want relay")),
            Err(_) => false,
        },
        stream_hnsw: match value(args, "stream-hnsw") {
            Ok("true") => true,
            Ok("false") => false,
            Ok(other) => return Err(format!("--stream-hnsw={other}: want true or false")),
            Err(_) => STREAM_HNSW_BY_DEFAULT,
        },
    })
}

#[derive(Clone, Copy, PartialEq)]
enum Route {
    Vector(Backend),
    Bm25,
    Hybrid(FusionMode),
}

const ROUTES: [(&str, Route); 5] = [
    ("full scan", Route::Vector(Backend::FullScan)),
    ("HNSW", Route::Vector(Backend::Hnsw)),
    ("BM25", Route::Bm25),
    ("hybrid RRF", Route::Hybrid(FusionMode::GlobalRank)),
    ("hybrid blend", Route::Hybrid(FusionMode::ScoreBlend)),
];

impl Route {
    fn backend(self) -> Backend {
        match self {
            Self::Vector(backend) => backend,
            Self::Bm25 | Self::Hybrid(_) => Backend::FullScan,
        }
    }
}

type Rows = Vec<(u64, u32)>;

#[derive(Clone, Copy)]
struct Query<'a> {
    vector: &'a [f32],
    text: &'a str,
    filter: &'a str,
}

async fn ask(at: &CoordinatorServiceImpl, route: Route, query: Query<'_>, k: u32) -> Rows {
    let Query {
        vector,
        text,
        filter,
    } = query;
    let failed = |e: tonic::Status| panic!("the search failed: {e}");
    match route {
        Route::Vector(_) => {
            let request = SearchRequest {
                field: "vector".into(),
                embedding_model: TEST_MODEL.into(),
                vector: vector.to_vec(),
                k,
                filter: filter.into(),
                ..Default::default()
            };
            let answer = at.search(Request::new(request)).await;
            let hits = answer.unwrap_or_else(failed).into_inner().hits;
            hits.iter()
                .map(|hit| (hit.vector_id, hit.score.to_bits()))
                .collect()
        }
        Route::Bm25 => {
            let request = Bm25SearchRequest {
                text: text.into(),
                k,
                filter: filter.into(),
                analysis: Some(body_spec()),
                ..Default::default()
            };
            let answer = at.bm25_search(Request::new(request)).await;
            let hits = answer.unwrap_or_else(|e| panic!("BM25 failed: {e}"));
            let hits = hits.into_inner().hits;
            hits.iter()
                .map(|hit| (hit.doc_id, hit.score.to_bits()))
                .collect()
        }
        Route::Hybrid(mode) => {
            let request = HybridSearchRequest {
                field: "vector".into(),
                embedding_model: TEST_MODEL.into(),
                text: text.into(),
                analysis: Some(body_spec()),
                vector: vector.to_vec(),
                k,
                filter: filter.into(),
                legs: Some(HybridLegOptions {
                    fusion_mode: mode as i32,
                    leg_k: k,
                    ..Default::default()
                }),
                ..Default::default()
            };
            let answer = at.hybrid_search(Request::new(request)).await;
            let hits = answer.unwrap_or_else(|e| panic!("hybrid failed: {e}"));
            let hits = hits.into_inner().hits;
            hits.iter()
                .map(|hit| (hit.doc_id, hit.fused_score.to_bits()))
                .collect()
        }
    }
}

fn percentile(sorted: &[Duration], pct: usize) -> f64 {
    let at = (sorted.len() * pct / 100).min(sorted.len() - 1);
    sorted[at].as_secs_f64() * 1_000.0
}

/// Both arms of one route over the queries, printed as one table row.
async fn compare(
    label: (&str, &str),
    arms: [&CoordinatorServiceImpl; 2],
    route: Route,
    run: Run<'_>,
) {
    let mut times = [Vec::new(), Vec::new()];
    let mut differ = 0;
    let mut rows = 0;
    // One untimed pass warms connections and page cache.
    for arm in arms {
        let first = run.queries().next().expect("at least one query");
        ask(arm, route, first, run.k).await;
    }
    for (n, query) in run.queries().enumerate() {
        let mut answers = [Rows::new(), Rows::new()];
        for turn in 0..2 {
            let arm = (n + turn) % 2;
            let started = Instant::now();
            answers[arm] = ask(arms[arm], route, query, run.k).await;
            times[arm].push(started.elapsed());
        }
        differ += usize::from(answers[0] != answers[1]);
        rows += answers[0].len();
    }
    times.iter_mut().for_each(|arm| arm.sort());
    let [one, streamed] = times.map(|arm| (percentile(&arm, 50), percentile(&arm, 99)));
    println!(
        "| {} | {} | {} | {:.2} / {:.2} | {:.2} / {:.2} | {:+.0}% | {} | {differ} of {} |",
        label.0,
        label.1,
        run.k,
        one.0,
        one.1,
        streamed.0,
        streamed.1,
        (streamed.0 / one.0 - 1.0) * 100.0,
        rows / run.texts.len(),
        run.texts.len(),
    );
}

#[derive(Clone, Copy)]
struct Run<'a> {
    vectors: &'a [f32],
    texts: &'a [String],
    filter: &'a str,
    dim: usize,
    k: u32,
}

impl<'a> Run<'a> {
    fn queries(self) -> impl Iterator<Item = Query<'a>> {
        let filter = self.filter;
        let vectors = self.vectors.chunks(self.dim);
        vectors.zip(self.texts).map(move |(vector, text)| Query {
            vector,
            text,
            filter,
        })
    }
}

/// The two arms over `addrs`: one answer per shard, and streamed.
fn arms(addrs: Vec<String>, stream_hnsw: bool) -> [CoordinatorServiceImpl; 2] {
    let one = CoordinatorServiceImpl::new(addrs)
        .with_bm25(Some(NATIVE_ANALYSIS_BACKEND.into()), Default::default())
        .with_stream_search(false)
        .with_bm25_stream(false);
    let streamed = one
        .clone()
        .with_stream_search(true)
        .with_stream_hnsw(stream_hnsw)
        .with_bm25_stream(true);
    [one, streamed]
}

async fn measure(args: &Args) -> Result<(), String> {
    let vectors = unit_vectors(args.queries, args.dim, 0x57B3_0002);
    let texts = shard::query_texts(args.queries);
    println!("| Slow shard | Route | k | one answer p50 / p99 ms | streamed p50 / p99 ms | streamed p50 | rows | answers that differ |");
    println!("|---|---|---|---|---|---|---|---|");
    for &backend in &args.backends {
        let shards = ShardProcess::start_all(
            args.shards,
            args.rows_per_shard,
            args.dim,
            backend,
            args.on_disk,
        )?;
        let near: Vec<String> = shards.iter().map(|shard| shard.addr.clone()).collect();
        let last = shards.last().expect("at least one shard");
        let mut far = near.clone();
        *far.last_mut().expect("at least one shard") = FarLink::start(&last.addr, args.far).await;
        for (slow, addrs) in SLOW.into_iter().zip([&near, &far, &near]) {
            if !args.slow.is_empty() && !args.slow.iter().any(|one| one == slow) {
                continue;
            }
            let relay = match args.over_relay {
                true => Some(placed::start_relay(addrs).await?),
                false => None,
            };
            let filter = relay.as_ref().map_or("", |relay| &relay.filter);
            let addrs = relay
                .as_ref()
                .map_or(addrs.clone(), |r| vec![r.addr.clone()]);
            let [one, streamed] = arms(addrs, args.stream_hnsw);
            let mut run = Run {
                vectors: &vectors,
                texts: &texts,
                filter,
                dim: args.dim,
                k: 1,
            };
            let _busy = (slow == "busy").then(|| Busy::start(last.pid()));
            for (name, route) in ROUTES.into_iter().filter(|(_, r)| r.backend() == backend) {
                if !args.routes.is_empty() && !args.routes.iter().any(|one| one == name) {
                    continue;
                }
                // A text's term statistics are fetched once and then held, so
                // the arm that asks for a text first would pay for both.
                for query in run.queries() {
                    ask(&one, route, query, 1).await;
                    ask(&streamed, route, query, 1).await;
                }
                for &k in &args.ks {
                    run.k = k;
                    compare((slow, name), [&one, &streamed], route, run).await;
                }
            }
        }
    }
    Ok(())
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), String> {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    if argv.first().is_some_and(|arg| arg == shard::ROLE) {
        return shard::serve(&argv[1..]).await;
    }
    measure(&parse(&argv)?).await
}
