//! Not a test of behavior: what beam a shard needs for its share of a
//! fleet's top k. A fleet of `PROFILE_SHARDS` equal shards holds about
//! `k / shards` of the global top `k` per shard; this measures one shard
//! (`PROFILE_ROWS` rows) walking at beams from that share up to `k`, and
//! reports, per beam, the time, rows scored, and recall of the shard's
//! exact top `m` (its true share of each query's global top `k`).
//! `cargo test --release --test hnsw stream_profile_share -- --ignored --nocapture --test-threads=1`

use super::*;
use pipestream_search::vector::VectorSearchOptions;
use std::collections::HashSet;
use std::time::Instant;

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[test]
#[ignore = "a measurement, run by hand"]
fn stream_profile_share() {
    let rows = env_usize("PROFILE_ROWS", 125_000);
    let dim = env_usize("PROFILE_DIM", 32);
    let shards = env_usize("PROFILE_SHARDS", 8);
    let queries_n = env_usize("PROFILE_QUERIES", 30);
    let corpus = unit_vectors(rows, dim, 0x5EED_0011);
    let mut index = VectorIndex::create(HNSW, dim, 8).unwrap();
    index.add(&corpus, dim).unwrap();
    index.prepare().unwrap();
    let queries = unit_vectors(queries_n, dim, 0x5EED_0012);
    println!("one shard of {rows} rows, {dim} dims, as 1 of {shards}");
    println!("k | share m | rows returned | beam | ms/query | recall of shard top m");
    for k in [100usize, 1_000, 10_000] {
        let m = k.div_ceil(shards);
        let p = 1.0 / shards as f64;
        let sigma = (k as f64 * p * (1.0 - p)).sqrt();
        let lucene = (k as f64 * p + 3.0 * sigma).ceil() as usize;
        let mut beams = vec![lucene, 2 * lucene, 4 * lucene, k];
        beams.sort_unstable();
        beams.dedup();
        for beam in beams.into_iter().filter(|&b| b <= k) {
            let (mut ms, mut recall) = (0.0, 0.0);
            for pass in 0..2 {
                for q in queries.chunks_exact(dim) {
                    let started = Instant::now();
                    let r = index
                        .try_search(
                            q,
                            lucene,
                            VectorSearchOptions::new().with_candidate_depth(beam),
                        )
                        .unwrap();
                    let t = started.elapsed().as_secs_f64() * 1e3;
                    if pass == 1 {
                        ms += t;
                        let mut exact: Vec<(usize, f32)> = corpus
                            .chunks_exact(dim)
                            .enumerate()
                            .map(|(i, row)| (i, pipestream_search::exact_vectors::dot(row, q)))
                            .collect();
                        exact.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
                        let truth: HashSet<i64> =
                            exact[..m].iter().map(|(i, _)| *i as i64).collect();
                        let found = r.slots.iter().filter(|s| truth.contains(s)).count();
                        recall += found as f64 / m as f64;
                    }
                }
            }
            let n = queries_n as f64;
            println!(
                "{k} | {m} | {lucene} | {beam} | {:.2} | {:.4}",
                ms / n,
                recall / n
            );
        }
    }
}

/// Not a test of behavior: the most a live cutoff can save one shard. The
/// shard holds `PROFILE_ROWS` of a fleet of `PROFILE_SHARDS` such shards;
/// its stream starts with the exact global `k`-th as the live floor (an
/// oracle no fleet has), and the walk prunes against it only when
/// `PROTOMOLT_TRIAL_LIVE_PRUNE_G` is set. Prints rows scored, rows sent
/// and recall of the shard's true share, against no floor at all.
#[test]
#[ignore = "a measurement, run by hand"]
fn stream_profile_oracle() {
    let rows = env_usize("PROFILE_ROWS", 125_000);
    let shards = env_usize("PROFILE_SHARDS", 8);
    let queries_n = env_usize("PROFILE_QUERIES", 20);
    let data = super::profile_data::ProfileData::load(shards, rows, queries_n, 0x5EED_0021);
    let dim = data.dim;
    let index = data.shard_index(0);
    let shard_end = data.starts[1];
    let queries = data.queries.clone();
    println!("shard 0 ({shard_end} rows) of {shards}, {}", data.label);
    println!("k | floor | rows scored | rows sent | ms | recall of shard share");
    // PROFILE_FLOOR_RANK: the preset cutoff is the global (k*rank)-th, a
    // margin below the k-th. PROFILE_BEAMS: unpruned beams, as fractions
    // of k, to compare at equal recall.
    let rank: f64 = std::env::var("PROFILE_FLOOR_RANK")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1.0);
    let beams: Vec<f64> = std::env::var("PROFILE_BEAMS")
        .ok()
        .map(|v| v.split(',').filter_map(|b| b.parse().ok()).collect())
        .unwrap_or_default();
    let ks: Vec<usize> = std::env::var("PROFILE_KS")
        .ok()
        .map(|v| v.split(',').filter_map(|b| b.parse().ok()).collect())
        .unwrap_or_else(|| vec![100, 1_000, 10_000]);
    println!("cutoff at global rank k*{rank}");
    for k in ks {
        let runs: Vec<(Option<f64>, bool)> = [(None, false), (None, true)]
            .into_iter()
            .chain(beams.iter().map(|&b| (Some(b), false)))
            .collect();
        for (beam, oracle) in runs {
            let (mut scored, mut sent, mut ms, mut recall) = (0usize, 0usize, 0.0, 0.0);
            for q in queries.chunks_exact(dim) {
                let cut = ((k as f64 * rank).ceil() as usize).max(k);
                let all = data.exact_top(q, cut);
                let kth = all[cut - 1].1;
                let share: HashSet<i64> = all[..k]
                    .iter()
                    .filter(|(i, _)| (*i as usize) < shard_end)
                    .map(|(i, _)| *i as i64)
                    .collect();
                let depth = beam.map_or(k, |b| ((k as f64 * b).ceil() as usize).max(16));
                let floor = oracle.then_some(kth);
                let (got, units, emitted, took) = shard_walk(&index, q, depth, (k, shards), floor);
                ms += took;
                scored += units;
                sent += emitted;
                let found = share.iter().filter(|s| got.contains(s)).count();
                recall += found as f64 / share.len().max(1) as f64;
            }
            let n = queries_n as f64;
            println!(
                "{k} | {} | {:.0} | {:.0} | {:.2} | {:.4}",
                match (beam, oracle) {
                    (Some(b), _) => format!("none, beam k*{b}"),
                    (None, true) => "exact global cutoff".to_string(),
                    (None, false) => "none".to_string(),
                },
                scored as f64 / n,
                sent as f64 / n,
                ms / n,
                recall / n
            );
        }
    }
}

/// One pruning walk of shard 0 at `depth`, its floor preset to `floor`
/// when given: the rows it sent, its work units, rows emitted and ms.
fn shard_walk(
    index: &pipestream_search::vector::VectorIndex,
    q: &[f32],
    depth: usize,
    (k, shards): (usize, usize),
    floor: Option<f32>,
) -> (HashSet<i64>, usize, usize, f64) {
    use pipestream_search::vector::{FloorPruneSpec, VectorStreamBatch, VectorStreamControl};
    let mut options = VectorSearchOptions::new()
        .with_candidate_depth(depth)
        .with_floor_prune(FloorPruneSpec {
            enabled: true,
            floor_k: k,
            share_ppm: 1_000_000 / shards as u32,
            greediness_ppm: 0,
            clamp_min: env_usize("PROFILE_CLAMP_MIN", 16),
        });
    if let Some(kth) = floor {
        options = options.with_initial_threshold(kth.next_down());
    }
    let mut got = HashSet::new();
    let started = Instant::now();
    let summary = index
        .try_search_streaming_controlled(
            q,
            options,
            |b: &VectorStreamBatch<'_>| {
                got.extend(b.slots.iter().copied());
                VectorStreamControl::Continue
            },
            || VectorStreamControl::Continue,
        )
        .unwrap();
    let ms = started.elapsed().as_secs_f64() * 1e3;
    (got, summary.units_scanned, summary.emitted, ms)
}
