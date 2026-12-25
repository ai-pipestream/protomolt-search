//! Not a test of behavior: where one shard's streamed walk spends its time.
//! One shard of a [`ProfileData`] fleet (`PROFILE_PROBE_SHARD`), every
//! query, at each `k` of `PROFILE_KS`, three walks:
//!
//! - `plain`: the streamed walk at a beam of `k`, no floor.
//! - `cutoff`: the share-first walk, pruning against the exact k-th score
//!   of the whole fleet (the highest floor a coordinator can hold), held
//!   back until the share beam is out. Needs
//!   `PROTOMOLT_TRIAL_SHARE_FIRST_HOLD_FLOOR` set by the caller.
//! - `plain, same rows`: the plain walk at the beam that scores about as
//!   many rows as `cutoff` did, the best a pruned walk of that size can do.
//!
//! Each walk runs `PROFILE_REPEATS` times (default 5) and the fastest is
//! kept. With the `walk-counters` feature it also prints the walk's event
//! counts per row scored.

use std::collections::HashSet;
use std::time::Instant;

use pipestream_search::hnsw::counters;
use pipestream_search::vector::{
    FloorPruneSpec, ShareFirst, VectorIndex, VectorSearchOptions, VectorStreamBatch,
    VectorStreamControl,
};

use super::profile_data::ProfileData;

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_f32(name: &str, default: f32) -> f32 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// One walk measured: fastest ms, rows scored, rows found of the shard's
/// part of the answer, and the event counts of one run.
#[derive(Default, Clone)]
struct Measured {
    ms: f64,
    scored: f64,
    found: f64,
    counts: Vec<f64>,
}

impl Measured {
    fn add(&mut self, other: &Measured) {
        self.ms += other.ms;
        self.scored += other.scored;
        self.found += other.found;
        if self.counts.is_empty() {
            self.counts = vec![0.0; other.counts.len()];
        }
        for (a, b) in self.counts.iter_mut().zip(&other.counts) {
            *a += b;
        }
    }
}

/// Run `options` at `depth` `repeats` times; the fastest run's time.
fn measure(
    index: &VectorIndex,
    q: &[f32],
    depth: usize,
    options: &VectorSearchOptions<'_>,
    (base, ours, repeats): (u64, &HashSet<u64>, usize),
) -> Measured {
    let mut best = Measured {
        ms: f64::INFINITY,
        ..Default::default()
    };
    for _ in 0..repeats {
        let mut got: Vec<u64> = Vec::new();
        counters::take();
        let started = Instant::now();
        let summary = index
            .try_search_streaming_controlled(
                q,
                (*options).with_candidate_depth(depth),
                |b: &VectorStreamBatch<'_>| {
                    got.extend(
                        b.slots
                            .iter()
                            .filter(|s| **s >= 0)
                            .map(|s| *s as u64 + base),
                    );
                    VectorStreamControl::Continue
                },
                || VectorStreamControl::Continue,
            )
            .unwrap();
        let ms = started.elapsed().as_secs_f64() * 1e3;
        let counts = counters::take();
        if ms < best.ms {
            got.sort_unstable();
            got.dedup();
            best = Measured {
                ms,
                scored: summary.units_scanned as f64,
                found: got.iter().filter(|id| ours.contains(id)).count() as f64,
                counts: counts.iter().map(|&c| c as f64).collect(),
            };
        }
    }
    best
}

/// A reader that keeps the top `k`, as a coordinator asks of a shard.
fn top(k: usize) -> VectorSearchOptions<'static> {
    VectorSearchOptions::new().with_top_rows(k)
}

/// The plain beam whose walk scores about `rows` rows.
fn depth_for_rows(index: &VectorIndex, q: &[f32], rows: f64, k: usize) -> usize {
    let plain = top(k);
    let none = HashSet::new();
    let (mut lo, mut hi) = (16usize, k);
    for _ in 0..12 {
        if hi - lo <= k / 200 + 1 {
            break;
        }
        let mid = (lo + hi) / 2;
        let got = measure(index, q, mid, &plain, (0, &none, 1)).scored;
        if got < rows {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    (lo + hi) / 2
}

#[test]
#[ignore = "a measurement, run by hand"]
fn stream_profile_walk_cost() {
    let rows = env_usize("PROFILE_ROWS", 125_000);
    let shards = env_usize("PROFILE_SHARDS", 8);
    let queries_n = env_usize("PROFILE_QUERIES", 50);
    let probe = env_usize("PROFILE_PROBE_SHARD", 0);
    let repeats = env_usize("PROFILE_REPEATS", 5);
    let ks: Vec<usize> = std::env::var("PROFILE_KS")
        .ok()
        .map(|v| v.split(',').filter_map(|b| b.trim().parse().ok()).collect())
        .unwrap_or_else(|| vec![10_000]);
    let share_first = ShareFirst {
        lambda: env_f32("PROFILE_LAMBDA", 128.0),
        spare: env_f32("PROFILE_SPARE", 0.4),
    };
    let data = ProfileData::load(shards, rows, queries_n, 0x5EED_0031);
    let index = data.shard_index(probe);
    let (lo, hi) = (data.starts[probe] as u64, data.starts[probe + 1] as u64);
    println!(
        "shard {probe} of {shards}, {} rows, {}",
        hi - lo,
        data.label
    );
    for &k in &ks {
        let names = ["plain", "cutoff", "plain, same rows"];
        let mut sums = vec![Measured::default(); names.len()];
        let mut held = 0.0;
        for q in data.queries.chunks_exact(data.dim) {
            let exact = data.exact_top(q, k);
            let ours: HashSet<u64> = exact
                .iter()
                .map(|r| r.0)
                .filter(|id| (lo..hi).contains(id))
                .collect();
            held += ours.len() as f64;
            let kth = exact.last().map_or(f32::NEG_INFINITY, |r| r.1);
            let ctx = (lo, &ours, repeats);
            let plain = measure(&index, q, k, &top(k), ctx);
            let mut cut = top(k)
                .with_floor_prune(FloorPruneSpec {
                    enabled: true,
                    floor_k: k,
                    share_ppm: (1e6 / shards as f64) as u32,
                    greediness_ppm: 0,
                    clamp_min: 16,
                })
                .with_share_first(share_first);
            if kth.is_finite() {
                cut = cut.with_initial_threshold(kth.next_down());
            }
            let cutoff = measure(&index, q, k, &cut, ctx);
            let depth = depth_for_rows(&index, q, cutoff.scored, k);
            let same = measure(&index, q, depth, &top(k), ctx);
            for (sum, m) in sums.iter_mut().zip([plain, cutoff, same]) {
                sum.add(&m);
            }
        }
        print_k(k, queries_n as f64, held, &names, &sums);
    }
}

fn print_k(k: usize, n: f64, held: f64, names: &[&str], sums: &[Measured]) {
    println!(
        "-- k {k}: the shard holds {:.0} of the answer per query",
        held / n
    );
    println!("walk | ms | rows scored | ns per row | recall of the shard's part");
    for (name, m) in names.iter().zip(sums) {
        println!(
            "{name} | {:.3} | {:.0} | {:.1} | {:.4}",
            m.ms / n,
            m.scored / n,
            m.ms * 1e6 / m.scored.max(1.0),
            m.found / held.max(1.0)
        );
    }
    if sums.iter().all(|m| m.counts.iter().all(|&c| c == 0.0)) {
        return;
    }
    println!(
        "event | {} (per query, then per row scored)",
        names.join(" | ")
    );
    for (i, event) in counters::NAMES.iter().enumerate() {
        let cells: Vec<String> = sums
            .iter()
            .map(|m| {
                format!(
                    "{:.0} ({:.3})",
                    m.counts[i] / n,
                    m.counts[i] / m.scored.max(1.0)
                )
            })
            .collect();
        println!("{event} | {}", cells.join(" | "));
    }
}
