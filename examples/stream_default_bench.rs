//! Time the transports of a single dense leaf against each other on one
//! host: `BALANCED` on a unary coordinator (staged bit-plane top-k where the
//! host and image allow it), `EXHAUSTIVE` on a unary coordinator, and
//! `EXHAUSTIVE` on a streaming one. Shards run in-process over loopback gRPC.
//!
//! Every streamed answer is first held to the unary exhaustive answer bit
//! for bit; the run fails before timing anything if one differs. The receipt
//! of each arm is printed, so a `BALANCED` arm that fell back to an
//! exhaustive scan (a host without the bit-plane kernels) says so instead of
//! posing as staged.
//!
//! ```text
//! cargo run --release --example stream_default_bench -- \
//!     --shards=4 --rows-per-shard=250000 --dim=256 --queries=64 --k=10,10000
//! ```

use std::time::{Duration, Instant};

use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::{build_shards, fit_calibration, start_node, unit_vectors};
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    search_query, selection_query, DenseExecutionMode as Mode, DenseQuery, QueryRequest,
    QueryResponse, SearchQuery, SelectionQuery,
};
use tonic::Request;

const BITS: usize = 4;

struct Args {
    shards: usize,
    rows_per_shard: usize,
    dim: usize,
    queries: usize,
    ks: Vec<u32>,
}

fn value<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
    let prefix = format!("--{name}=");
    args.iter()
        .find_map(|arg| arg.strip_prefix(prefix.as_str()))
}

fn number(args: &[String], name: &str) -> Result<usize, String> {
    let raw = value(args, name).ok_or_else(|| format!("--{name} is required"))?;
    raw.parse()
        .map_err(|e| format!("--{name}={raw}: {e}"))
        .and_then(|n: usize| {
            if n == 0 {
                Err(format!("--{name} must be positive"))
            } else {
                Ok(n)
            }
        })
}

fn parse(args: &[String]) -> Result<Args, String> {
    let ks = value(args, "k")
        .ok_or("--k is required, e.g. --k=10,10000")?
        .split(',')
        .map(|k| k.parse::<u32>().map_err(|e| format!("--k={k}: {e}")))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Args {
        shards: number(args, "shards")?,
        rows_per_shard: number(args, "rows-per-shard")?,
        dim: number(args, "dim")?,
        queries: number(args, "queries")?,
        ks,
    })
}

fn dense(vector: &[f32], k: u32, mode: Mode) -> QueryRequest {
    QueryRequest {
        k,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Search(SearchQuery {
                id: "vec".into(),
                query: Some(search_query::Query::Dense(DenseQuery {
                    field: "vector".into(),
                    embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                    vector: vector.to_vec(),
                    execution_mode: mode as i32,
                    ..Default::default()
                })),
            })),
        }),
        ..Default::default()
    }
}

async fn run(coordinator: &CoordinatorServiceImpl, request: QueryRequest) -> QueryResponse {
    coordinator
        .query(Request::new(request))
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}"))
        .into_inner()
}

fn bits(response: &QueryResponse) -> Vec<(u64, u32)> {
    response
        .hits
        .iter()
        .map(|h| (h.doc_id, h.score.to_bits()))
        .collect()
}

fn percentile(sorted: &[Duration], pct: usize) -> Duration {
    sorted[(sorted.len() * pct / 100).min(sorted.len() - 1)]
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), String> {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let args = parse(&argv)?;
    let rows = args.shards * args.rows_per_shard;
    eprintln!(
        "building {} shards x {} rows, dim {}",
        args.shards, args.rows_per_shard, args.dim
    );
    let corpus = unit_vectors(rows, args.dim, 0x57B3_0001);
    let sample = rows.min(4_096) * args.dim;
    let (shift, scale) = fit_calibration(args.dim, BITS, &corpus[..sample]);
    let mut addrs = Vec::new();
    for shard in build_shards(&corpus, args.dim, BITS, args.shards, &shift, &scale) {
        let (addr, _handle) = start_node(
            shard.index,
            NodeConfig {
                slot_offset: shard.slot_offset,
                vector_embedding: pipestream_search::harness::test_embedding(args.dim),
                ..Default::default()
            },
        )
        .await;
        addrs.push(addr);
    }
    drop(corpus);
    let unary = CoordinatorServiceImpl::new(addrs);
    let streaming = unary.clone().with_stream_search(true);
    let queries = unit_vectors(args.queries, args.dim, 0x57B3_0002);
    let arms: [(&str, &CoordinatorServiceImpl, Mode); 3] = [
        ("unary BALANCED", &unary, Mode::Balanced),
        ("unary EXHAUSTIVE", &unary, Mode::Exhaustive),
        ("streamed EXHAUSTIVE", &streaming, Mode::Exhaustive),
    ];
    for &k in &args.ks {
        for query in queries.chunks(args.dim) {
            let reference = bits(&run(&unary, dense(query, k, Mode::Exhaustive)).await);
            let streamed = bits(&run(&streaming, dense(query, k, Mode::Exhaustive)).await);
            if streamed != reference {
                return Err(format!(
                    "k={k}: the streamed answer differs from the unary one"
                ));
            }
        }
        for (label, coordinator, mode) in arms {
            // One untimed pass warms connections and page cache.
            let warm = run(coordinator, dense(&queries[..args.dim], k, mode)).await;
            let receipt = warm.dense_execution.unwrap_or_default();
            let mut times = Vec::with_capacity(args.queries);
            for query in queries.chunks(args.dim) {
                let started = Instant::now();
                run(coordinator, dense(query, k, mode)).await;
                times.push(started.elapsed());
            }
            times.sort();
            println!(
                "k={k:>6} {label:<20} p50={:>9.2?} p99={:>9.2?} resolved={:?} shape={:?} \
                 technique={:?} fallback={:?}",
                percentile(&times, 50),
                percentile(&times, 99),
                receipt.resolved_mode(),
                receipt.shape(),
                receipt.techniques.first().map(|t| t.technique()),
                receipt.fallback_reason,
            );
        }
    }
    Ok(())
}
