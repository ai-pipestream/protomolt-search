//! Not a test of behavior: where a streamed HNSW search spends its time
//! against the unary one. Two levels:
//! - `stream_profile_provider`: one shard, the provider alone, no transport.
//!   Unary `try_search` against `try_search_streaming_controlled` with a sink
//!   that only counts, same beam and floor options.
//! - `stream_profile_fleet`: `PROFILE_SHARDS` shards over loopback gRPC,
//!   unary `fanout_search` against `fanout_stream_search`, alternating query
//!   by query, `LOCAL_ONLY`.
//!
//! Sizes come from the environment: `PROFILE_ROWS` (rows per shard),
//! `PROFILE_DIM`, `PROFILE_QUERIES`, `PROFILE_SHARDS`, `PROFILE_KS`
//! (comma separated), `PROFILE_ROUTE` (`both`, `unary`, `stream`),
//! `PROFILE_CLAMP_MIN` (the request's `floor_clamp_min`).
//! `cargo test --release --test hnsw stream_profile -- --ignored --nocapture --test-threads=1`

use super::*;
use pipestream_search::coordinator::RequestFilters;
use pipestream_search::pb::FloorPruneMode;
use pipestream_search::vector::{
    FloorPruneSpec, VectorSearchOptions, VectorStreamBatch, VectorStreamControl,
};
use std::collections::HashSet;
use std::time::Instant;

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_ks() -> Vec<usize> {
    std::env::var("PROFILE_KS")
        .ok()
        .map(|v| v.split(',').filter_map(|s| s.trim().parse().ok()).collect())
        .unwrap_or_else(|| vec![100, 1_000, 10_000])
}

fn route() -> String {
    std::env::var("PROFILE_ROUTE").unwrap_or_else(|_| "both".into())
}

fn exact_top(corpus: &[f32], dim: usize, query: &[f32], k: usize) -> Vec<(u64, f32)> {
    let mut scored: Vec<(u64, f32)> = corpus
        .chunks_exact(dim)
        .enumerate()
        .map(|(i, row)| (i as u64, pipestream_search::exact_vectors::dot(row, query)))
        .collect();
    scored.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    scored.truncate(k);
    scored
}

fn build_shard(rows: &[f32], dim: usize) -> VectorIndex {
    let mut index = VectorIndex::create(HNSW, dim, 8).unwrap();
    index.add(rows, dim).unwrap();
    index.prepare().unwrap();
    index
}

fn floor_options(k: usize, shards: usize) -> VectorSearchOptions<'static> {
    VectorSearchOptions::new()
        .with_candidate_depth(k)
        .with_floor_prune(FloorPruneSpec {
            enabled: true,
            floor_k: k,
            share_ppm: 1_000_000 / shards as u32,
            greediness_ppm: 1_000_000,
            clamp_min: 1,
        })
}

#[test]
#[ignore = "a measurement, run by hand"]
fn stream_profile_provider() {
    let rows = env_usize("PROFILE_ROWS", 125_000);
    let dim = env_usize("PROFILE_DIM", 32);
    let queries_n = env_usize("PROFILE_QUERIES", 30);
    let shards = env_usize("PROFILE_SHARDS", 8);
    let corpus = unit_vectors(rows, dim, 0x5EED_0001);
    let built = Instant::now();
    let index = build_shard(&corpus, dim);
    println!(
        "one shard, {rows} rows, {dim} dims, built in {:.1} s",
        built.elapsed().as_secs_f64()
    );
    let queries = unit_vectors(queries_n, dim, 0x5EED_0002);
    println!("k | unary ms | stream ms | ratio | rows scored | rows emitted | batches | polls | same rows");
    for k in env_ks() {
        let (mut unary_ms, mut stream_ms) = (0.0, 0.0);
        let (mut scored, mut emitted, mut batches, mut polls) = (0usize, 0usize, 0usize, 0usize);
        let mut same = 0;
        let mut first: Vec<Vec<u64>> = Vec::new();
        let (mut varied, mut rows_changed, mut floors_sent, mut max_shard) =
            (0usize, 0usize, 0u64, 0u64);
        for pass in 0..2 {
            for q in queries.chunks_exact(dim) {
                let started = Instant::now();
                let unary = index.try_search(q, k, floor_options(k, shards)).unwrap();
                let u = started.elapsed().as_secs_f64() * 1e3;
                let mut rows_seen: Vec<(i64, f32)> = Vec::new();
                let (mut b, mut p) = (0usize, 0usize);
                let started = Instant::now();
                let summary = index
                    .try_search_streaming_controlled(
                        q,
                        floor_options(k, shards),
                        |batch: &VectorStreamBatch<'_>| {
                            b += 1;
                            rows_seen.extend(
                                batch
                                    .slots
                                    .iter()
                                    .copied()
                                    .zip(batch.scores.iter().copied()),
                            );
                            VectorStreamControl::Continue
                        },
                        || {
                            p += 1;
                            VectorStreamControl::Continue
                        },
                    )
                    .unwrap();
                let s = started.elapsed().as_secs_f64() * 1e3;
                if pass == 1 {
                    unary_ms += u;
                    stream_ms += s;
                    scored += summary.units_scanned;
                    emitted += summary.emitted;
                    batches += b;
                    polls += p;
                    rows_seen.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
                    rows_seen.truncate(k);
                    let u_rows: Vec<i64> =
                        unary.slots.iter().copied().filter(|s| *s >= 0).collect();
                    let s_rows: Vec<i64> = rows_seen.iter().map(|r| r.0).collect();
                    same += usize::from(u_rows == s_rows);
                }
            }
        }
        let n = queries_n as f64;
        println!(
            "{k} | {:.2} | {:.2} | {:.2} | {:.0} | {:.0} | {:.0} | {:.0} | {same}/{queries_n}",
            unary_ms / n,
            stream_ms / n,
            stream_ms / unary_ms,
            scored as f64 / n,
            emitted as f64 / n,
            batches as f64 / n,
            polls as f64 / n,
        );
    }
}

#[derive(Default)]
struct RouteCase {
    millis: Vec<f64>,
    recall: f64,
    emitted: u64,
    scanned: u64,
}

impl RouteCase {
    fn line(&mut self, label: &str, n: usize) -> String {
        self.millis.sort_by(f64::total_cmp);
        let mean = self.millis.iter().sum::<f64>() / self.millis.len().max(1) as f64;
        let p50 = self
            .millis
            .get(self.millis.len() / 2)
            .copied()
            .unwrap_or(0.0);
        format!(
            "{label:<10} mean {mean:>8.2} ms  p50 {p50:>8.2} ms  recall {:.4}  rows scanned/query {:>9.0}  rows emitted/query {:>9.0}",
            self.recall / n as f64,
            self.scanned as f64 / n as f64,
            self.emitted as f64 / n as f64,
        )
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement, run by hand"]
async fn stream_profile_fleet() {
    let rows = env_usize("PROFILE_ROWS", 125_000);
    let dim = env_usize("PROFILE_DIM", 32);
    let queries_n = env_usize("PROFILE_QUERIES", 30);
    let shards = env_usize("PROFILE_SHARDS", 8);
    let route = route();
    let corpus = unit_vectors(shards * rows, dim, 0x5EED_0003);
    let built = Instant::now();
    let mut addrs = Vec::new();
    for shard in 0..shards {
        let index = build_shard(&corpus[shard * rows * dim..(shard + 1) * rows * dim], dim);
        let config = NodeConfig {
            vector_embedding: pipestream_search::harness::test_embedding(dim),
            slot_offset: (shard * rows) as u64,
            ..Default::default()
        };
        addrs.push(start_node(index, config).await.0);
    }
    println!(
        "{shards} shards of {rows} rows, {dim} dims, built in {:.1} s, route {route}",
        built.elapsed().as_secs_f64()
    );
    let coordinator = CoordinatorServiceImpl::new(addrs)
        .with_stream_search(true)
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
    let queries = unit_vectors(queries_n, dim, 0x5EED_0004);
    for k in env_ks() {
        let filters = RequestFilters {
            floor_prune: Some(true),
            floor_k: Some(k as u32),
            floor_prune_mode: FloorPruneMode::LocalOnly,
            floor_clamp_min: std::env::var("PROFILE_CLAMP_MIN")
                .ok()
                .and_then(|v| v.parse().ok()),
            ..Default::default()
        };
        let mut unary = RouteCase::default();
        let mut streamed = RouteCase::default();
        let mut same = 0;
        let mut first: Vec<Vec<u64>> = Vec::new();
        let (mut varied, mut rows_changed, mut floors_sent, mut max_shard) =
            (0usize, 0usize, 0u64, 0u64);
        for pass in 0..2 {
            for (qi, q) in queries.chunks_exact(dim).enumerate() {
                let exact: HashSet<u64> = if pass == 1 {
                    exact_top(&corpus, dim, q, k)
                        .into_iter()
                        .map(|(id, _)| id)
                        .collect()
                } else {
                    HashSet::new()
                };
                let mut u_ids = Vec::new();
                if route != "stream" {
                    let started = Instant::now();
                    let r = coordinator
                        .fanout_search(&format!("u-{k}-{qi}"), q, k as u32, false, &filters)
                        .await
                        .unwrap();
                    let ms = started.elapsed().as_secs_f64() * 1e3;
                    if pass == 1 {
                        unary.millis.push(ms);
                        unary.recall += r
                            .hits
                            .iter()
                            .filter(|h| exact.contains(&h.vector_id))
                            .count() as f64
                            / k as f64;
                        u_ids = r.hits.iter().map(|h| h.vector_id).collect();
                    }
                }
                if route != "unary" {
                    let started = Instant::now();
                    let r = coordinator
                        .fanout_stream_search(&format!("s-{k}-{qi}"), q, k as u32, None, &filters)
                        .await
                        .unwrap();
                    let ms = started.elapsed().as_secs_f64() * 1e3;
                    let s_ids: Vec<u64> = r.hits.iter().map(|h| h.vector_id).collect();
                    if pass == 0 {
                        first.push(s_ids.clone());
                    } else {
                        let before: HashSet<u64> = first[qi].iter().copied().collect();
                        let changed = s_ids.iter().filter(|id| !before.contains(id)).count();
                        varied += usize::from(s_ids != first[qi]);
                        rows_changed += changed;
                        floors_sent += r.floors_sent;
                        max_shard += r
                            .summaries
                            .iter()
                            .map(|s| s.blocks_scanned)
                            .max()
                            .unwrap_or(0);
                    }
                    if pass == 1 {
                        streamed.millis.push(ms);
                        streamed.recall += r
                            .hits
                            .iter()
                            .filter(|h| exact.contains(&h.vector_id))
                            .count() as f64
                            / k as f64;
                        streamed.emitted += r.summaries.iter().map(|s| s.emitted).sum::<u64>();
                        streamed.scanned +=
                            r.summaries.iter().map(|s| s.blocks_scanned).sum::<u64>();
                        same += usize::from(!u_ids.is_empty() && s_ids == u_ids);
                    }
                }
            }
        }
        println!("-- k {k}");
        if route != "stream" {
            println!("{}", unary.line("unary", queries_n));
        }
        if route != "unary" {
            println!("{}", streamed.line("streamed", queries_n));
            println!(
                "streamed run to run: {varied}/{queries_n} queries differ, {:.1} rows/query changed; floors sent/query {:.1}; busiest shard scanned/query {:.0}",
                rows_changed as f64 / queries_n as f64,
                floors_sent as f64 / queries_n as f64,
                max_shard as f64 / queries_n as f64,
            );
        }
        if route == "both" {
            println!("same rows in the same order: {same}/{queries_n}");
        }
    }
}
