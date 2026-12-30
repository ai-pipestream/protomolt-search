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
//! `PROFILE_CLAMP_MIN` (the request's `floor_clamp_min`), `PROFILE_FLOOR_PRUNE`
//! (`0` asks without floor pruning, as a request that names none does),
//! `PROFILE_MODE` (`seeded` for `SEEDED_CAP`, else `LOCAL_ONLY`) and
//! `PROFILE_WIDEN_ALONE=1` (each shard widens on its own findings).
//! `cargo test --release --test hnsw stream_profile -- --ignored --nocapture --test-threads=1`

use super::*;
use pipestream_search::coordinator::{RequestFilters, StreamFanoutResult};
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

fn per_query(sum: Option<u64>, n: usize) -> String {
    sum.map_or_else(
        || "n/a".into(),
        |sum| format!("{:.0}", sum as f64 / n as f64),
    )
}

#[derive(Default)]
struct RouteCase {
    millis: Vec<f64>,
    recall: f64,
    /// Recall of each query, for the worst tenth.
    per_query: Vec<f64>,
    /// Rows sent and rows scored. `None` where the route does not report them.
    emitted: Option<u64>,
    scanned: Option<u64>,
    /// Shard walks of the measured pass: paused, went on past the bar,
    /// whose wait ended without a bar, widened at once, and all of them.
    walks: [u64; 5],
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
        let p95 = self
            .millis
            .get(self.millis.len() * 95 / 100)
            .copied()
            .unwrap_or(0.0);
        let p99 = self
            .millis
            .get(self.millis.len() * 99 / 100)
            .copied()
            .unwrap_or(0.0);
        let mut recalls = self.per_query.clone();
        recalls.sort_by(f64::total_cmp);
        let tenth = (recalls.len() / 10).max(1).min(recalls.len());
        let worst = recalls[..tenth].iter().sum::<f64>() / tenth.max(1) as f64;
        format!(
            "{label:<10} mean {mean:>8.2} ms  p50 {p50:>8.2} ms  p95 {p95:>8.2} ms  p99 {p99:>8.2} ms  recall {:.4}  worst 10% {worst:.4}  lowest {:.4}  rows scanned/query {:>9}  rows emitted/query {:>9}",
            self.recall / n as f64,
            recalls.first().copied().unwrap_or(0.0),
            per_query(self.scanned, n),
            per_query(self.emitted, n),
        )
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement, run by hand"]
async fn stream_profile_fleet() {
    let rows = env_usize("PROFILE_ROWS", 125_000);
    let queries_n = env_usize("PROFILE_QUERIES", 30);
    let shards = env_usize("PROFILE_SHARDS", 8);
    let route = route();
    let data = super::profile_data::ProfileData::load(shards, rows, queries_n, 0x5EED_0003);
    let built = Instant::now();
    let addrs = start_fleet(&data).await;
    let sizes: Vec<usize> = data.starts.windows(2).map(|w| w[1] - w[0]).collect();
    println!(
        "{shards} shards {sizes:?}, {}, ready in {:.1} s, route {route}",
        data.label,
        built.elapsed().as_secs_f64()
    );
    let coordinator = CoordinatorServiceImpl::new(addrs)
        .with_stream_search(true)
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
    for k in env_ks() {
        profile_k(&coordinator, &data, &route, k).await;
    }
}

/// One node per shard of `data` on loopback; their addresses. With
/// `PROFILE_DISK` naming a directory, each shard is a sealed segment on
/// disk, served by a node opened from it as after a restart: the first run
/// seals the shard's graph image there, later runs open what it wrote.
/// Without it the shards live only in memory, where a walk that ends
/// unsettled widens at once and never waits for the other shards.
async fn start_fleet(data: &super::profile_data::ProfileData) -> Vec<String> {
    let disk = std::env::var("PROFILE_DISK")
        .ok()
        .map(std::path::PathBuf::from);
    let mut addrs = Vec::new();
    for shard in 0..data.starts.len() - 1 {
        let mut config = NodeConfig {
            // The shards are graphs, and a node opens only what its settings name.
            vector_backend: HNSW.to_string(),
            vector_embedding: pipestream_search::harness::test_embedding(data.dim),
            slot_offset: data.starts[shard] as u64,
            ..Default::default()
        };
        let Some(dir) = &disk else {
            addrs.push(start_node(data.shard_index(shard), config).await.0);
            continue;
        };
        let image = data
            .cache_path(shard)
            .expect("PROFILE_DISK needs PROFILE_CACHE");
        let name = image.file_stem().unwrap().to_string_lossy().into_owned();
        let shard_dir = dir.join(&name);
        let sealed = shard_dir.join("SEALED");
        config.index_path = Some(shard_dir.join("shard.tv"));
        if !sealed.exists() {
            let _ = std::fs::remove_dir_all(&shard_dir);
            std::fs::create_dir_all(&shard_dir).unwrap();
            let node = pipestream_search::node::NodeServiceImpl::new(
                Some(data.shard_index(shard)),
                config.clone(),
            );
            let exact = pipestream_search::exact_vectors::ExactVectorStore::from_values(
                data.dim,
                data.shard_rows(shard).to_vec(),
            )
            .unwrap();
            let node = node.with_exact_vectors(Some(exact)).unwrap();
            node.flush_index().expect("seal the shard");
            drop(node);
            std::fs::write(&sealed, b"").unwrap();
        }
        addrs.push(
            pipestream_search::harness::start_opened_node(config)
                .await
                .0,
        );
    }
    addrs
}

/// The share of `k` of `ids` that are in `exact`.
fn recall_of(ids: &[u64], exact: &HashSet<u64>, k: usize) -> f64 {
    ids.iter().filter(|id| exact.contains(id)).count() as f64 / k as f64
}

/// How the streamed answers of the second pass differ from the first's.
#[derive(Default)]
struct RunToRun {
    first: Vec<Vec<u64>>,
    /// Streamed recall of each query, per pass.
    recall: [Vec<f64>; 2],
    varied: usize,
    rows_changed: usize,
    floors_sent: u64,
    max_shard: u64,
}

impl RunToRun {
    fn note(&mut self, pass: usize, qi: usize, ids: &[u64], r: &StreamFanoutResult) {
        if pass == 0 {
            self.first.push(ids.to_vec());
            return;
        }
        let before: HashSet<u64> = self.first[qi].iter().copied().collect();
        self.rows_changed += ids.iter().filter(|id| !before.contains(id)).count();
        self.varied += usize::from(ids != self.first[qi].as_slice());
        self.floors_sent += r.floors_sent;
        self.max_shard += r
            .summaries
            .iter()
            .map(|s| s.blocks_scanned)
            .max()
            .unwrap_or(0);
    }
}

/// The request `PROFILE_FLOOR_PRUNE`, `PROFILE_MODE`, `PROFILE_WIDEN_ALONE`
/// and `PROFILE_CLAMP_MIN` describe for an answer of `k` rows.
fn profile_filters(k: usize) -> RequestFilters {
    // PROFILE_FLOOR_PRUNE=0 asks as a request that names no pruning does.
    let prune = std::env::var("PROFILE_FLOOR_PRUNE").as_deref() != Ok("0");
    RequestFilters {
        floor_prune: prune.then_some(true),
        floor_k: prune.then_some(k as u32),
        floor_prune_mode: match (prune, std::env::var("PROFILE_MODE").as_deref()) {
            (false, _) => FloorPruneMode::Unspecified,
            (true, Ok("seeded")) => FloorPruneMode::SeededCap,
            (true, _) => FloorPruneMode::LocalOnly,
        },
        widen_alone: std::env::var("PROFILE_WIDEN_ALONE").as_deref() == Ok("1"),
        floor_clamp_min: std::env::var("PROFILE_CLAMP_MIN")
            .ok()
            .and_then(|v| v.parse().ok()),
        ..Default::default()
    }
}

/// Every query twice at `k`, unary and streamed as `route` asks; the
/// second pass is measured.
async fn profile_k(
    coordinator: &CoordinatorServiceImpl,
    data: &super::profile_data::ProfileData,
    route: &str,
    k: usize,
) {
    let filters = profile_filters(k);
    let (mut unary, mut streamed) = (RouteCase::default(), RouteCase::default());
    let (mut same, mut runs) = (0, RunToRun::default());
    let exacts: Vec<HashSet<u64>> = data
        .queries
        .chunks_exact(data.dim)
        .map(|q| data.exact_top(q, k).into_iter().map(|(id, _)| id).collect())
        .collect();
    for pass in 0..2 {
        for (qi, q) in data.queries.chunks_exact(data.dim).enumerate() {
            let exact = &exacts[qi];
            let mut u_ids = Vec::new();
            let mut u_note = String::new();
            if route != "stream" {
                let started = Instant::now();
                let r = coordinator
                    .fanout_search(&format!("u-{k}-{qi}"), q, k as u32, false, &filters)
                    .await
                    .unwrap();
                if pass == 1 {
                    unary.millis.push(started.elapsed().as_secs_f64() * 1e3);
                    u_ids = r.hits.iter().map(|h| h.vector_id).collect();
                    let recall = recall_of(&u_ids, exact, k);
                    unary.recall += recall;
                    *unary.scanned.get_or_insert(0) += r
                        .shard_stats
                        .iter()
                        .flatten()
                        .map(|s| s.graph_rows_scored + s.tail_enumerated_rows)
                        .sum::<u64>();
                    unary.per_query.push(recall);
                    let stats = r.shard_stats.iter().flatten();
                    let rows: u64 = stats
                        .clone()
                        .map(|s| s.graph_rows_scored + s.tail_enumerated_rows)
                        .sum();
                    let doubled = stats.clone().filter(|s| s.beam_doublings > 0).count();
                    let restarts: u32 = stats.clone().map(|s| s.entry_restarts).sum();
                    let most = stats.map(|s| s.beam_doublings).max().unwrap_or(0);
                    u_note = format!(
                        "unary recall {recall:.4} rows {rows} shards doubled {doubled} most doublings {most} restarts {restarts}"
                    );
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
                runs.note(pass, qi, &s_ids, &r);
                runs.recall[pass].push(recall_of(&s_ids, exact, k));
                if pass == 1 {
                    streamed.millis.push(ms);
                    let recall = recall_of(&s_ids, exact, k);
                    streamed.recall += recall;
                    streamed.per_query.push(recall);
                    *streamed.emitted.get_or_insert(0) +=
                        r.summaries.iter().map(|s| s.emitted).sum::<u64>();
                    *streamed.scanned.get_or_insert(0) +=
                        r.summaries.iter().map(|s| s.blocks_scanned).sum::<u64>();
                    for w in r.summaries.iter() {
                        let n = w.widening.unwrap_or_default();
                        let counts = [n.paused, n.went_on, n.skipped_wait_ended, n.at_once, 1];
                        for (sum, n) in streamed.walks.iter_mut().zip(counts) {
                            *sum += u64::from(n);
                        }
                    }
                    same += usize::from(!u_ids.is_empty() && s_ids == u_ids);
                    if std::env::var("PROFILE_PER_QUERY").as_deref() == Ok("1") {
                        let w = r.summaries.iter().map(|s| s.widening.unwrap_or_default());
                        let (mut paused, mut went_on, mut at_once) = (0, 0, 0);
                        for n in w {
                            paused += n.paused;
                            went_on += n.went_on;
                            at_once += n.at_once;
                        }
                        let rows: u64 = r.summaries.iter().map(|s| s.blocks_scanned).sum();
                        let restarts: u32 = r.summaries.iter().map(|s| s.entry_restarts).sum();
                        println!(
                            "query k {k} q {qi} | {u_note} | streamed recall {recall:.4} rows {rows} paused {paused} went on {went_on} at once {at_once} restarts {restarts}"
                        );
                    }
                }
            }
        }
    }
    print_k(
        k,
        route,
        data.queries.len() / data.dim,
        (unary, streamed),
        (same, runs),
    );
}

fn print_k(
    k: usize,
    route: &str,
    queries_n: usize,
    (mut unary, mut streamed): (RouteCase, RouteCase),
    (same, runs): (usize, RunToRun),
) {
    println!("-- k {k}");
    if route != "stream" {
        println!("{}", unary.line("unary", queries_n));
    }
    if route != "unary" {
        println!("{}", streamed.line("streamed", queries_n));
        let [paused, went_on, wait_ended, at_once, walks] = streamed.walks;
        println!(
            "streamed shard walks: {walks}; paused {paused} (went on {went_on}, wait ended {wait_ended}); widened at once {at_once}; settled without widening {}",
            walks.saturating_sub(paused + at_once)
        );
        println!(
            "streamed run to run: {}/{queries_n} queries differ, {:.1} rows/query changed; floors sent/query {:.1}; busiest shard scanned/query {:.0}",
            runs.varied,
            runs.rows_changed as f64 / queries_n as f64,
            runs.floors_sent as f64 / queries_n as f64,
            runs.max_shard as f64 / queries_n as f64,
        );
        let [first, second] = &runs.recall;
        let moved: Vec<f64> = first
            .iter()
            .zip(second)
            .map(|(a, b)| (a - b).abs())
            .collect();
        let mean = |v: &[f64]| v.iter().sum::<f64>() / v.len().max(1) as f64;
        let worst = |v: &[f64]| {
            let mut v = v.to_vec();
            v.sort_by(f64::total_cmp);
            let tenth = (v.len() / 10).max(1).min(v.len());
            mean(&v[..tenth])
        };
        println!(
            "streamed recall by pass: {:.4} / {:.4}, worst 10% {:.4} / {:.4}; per query moved {:.4} on average, {:.4} at most",
            mean(first),
            mean(second),
            worst(first),
            worst(second),
            mean(&moved),
            moved.iter().copied().fold(0.0, f64::max),
        );
    }
    if route == "both" {
        println!("same rows in the same order: {same}/{queries_n}");
    }
}
