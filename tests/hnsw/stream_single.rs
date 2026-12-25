//! One shard alone: streaming must not make search worse. A shard of
//! `PROFILE_ROWS` rows (a [`ProfileData`] fleet of one) answers each query
//! three ways at each `k`, with a beam of `k`:
//!
//! - `plain`: the unary HNSW search.
//! - `stream`: a streamed search with no cutoff.
//! - `stream+cutoff`: a streamed search whose sink raises the floor to the
//!   k-th best row received so far, as a coordinator with this one shard
//!   would, with floor pruning on (`PROTOMOLT_TRIAL_*` from the caller).
//!
//! It prints rows scored, recall@k against the exact top `k`, mean ms and
//! the queries whose top `k` differs from plain.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashSet};
use std::time::Instant;

use pipestream_search::hnsw::HnswIndex;
use pipestream_search::vector::{
    FloorPruneSpec, VectorSearchOptions, VectorStreamBatch, VectorStreamControl,
};

use super::profile_data::ProfileData;

fn env_list<T: std::str::FromStr>(name: &str) -> Option<Vec<T>> {
    std::env::var(name)
        .ok()
        .map(|v| v.split(',').filter_map(|b| b.trim().parse().ok()).collect())
}

/// Totals of one way of answering.
#[derive(Default)]
struct Way {
    rows: f64,
    recall: f64,
    ms: f64,
    differs: usize,
}

#[test]
#[ignore = "a measurement, run by hand"]
fn stream_profile_single() {
    let rows = env_list::<usize>("PROFILE_ROWS").map_or(125_000, |v| v[0]);
    let queries_n = env_list::<usize>("PROFILE_QUERIES").map_or(200, |v| v[0]);
    let ks = env_list::<usize>("PROFILE_KS").unwrap_or_else(|| vec![10, 50, 100, 1_000, 10_000]);
    let data = ProfileData::load(1, rows, queries_n, 0x5EED_0051);
    let dim = data.dim;
    let index = data.shard_index(0);
    let path = data
        .cache_path(0)
        .expect("PROFILE_CACHE: the plain search loads the shard's image");
    let plain = HnswIndex::load(&path).unwrap();
    println!(
        "one shard of {rows} rows, {queries_n} queries, {}",
        data.label
    );
    // The beam every walk keeps: k and 0.4 * sqrt(rows) beside it.
    let spare = ((rows as f64).sqrt() * 0.4) as usize;
    println!("k | way | rows scored | recall@k | ms | queries differing from plain");
    for &k in &ks {
        let mut ways: [Way; 3] = Default::default();
        for q in data.queries.chunks_exact(dim) {
            let truth: HashSet<u64> = data.exact_top(q, k).iter().map(|r| r.0).collect();
            let recall =
                |ids: &[u64]| ids.iter().filter(|id| truth.contains(id)).count() as f64 / k as f64;
            let started = Instant::now();
            let (hits, answer) = plain
                .search_with_stats(q, k, k + spare, VectorSearchOptions::new())
                .unwrap();
            ways[0].ms += started.elapsed().as_secs_f64() * 1e3;
            let mut plain_ids: Vec<u64> = hits.iter().map(|h| u64::from(h.0)).collect();
            ways[0].rows += answer.stats.scored as f64;
            ways[0].recall += recall(&plain_ids);
            plain_ids.sort_unstable();
            for (w, cutoff) in [(1usize, false), (2, true)] {
                let mut options = VectorSearchOptions::new().with_candidate_depth(k);
                if cutoff {
                    options = options.with_floor_prune(FloorPruneSpec {
                        enabled: true,
                        floor_k: k,
                        share_ppm: 1_000_000,
                        greediness_ppm: 0,
                        clamp_min: 16,
                    });
                }
                let mut got: Vec<(u64, f32)> = Vec::new();
                let mut top: BinaryHeap<Reverse<u32>> = BinaryHeap::new();
                let mut floor = f32::NEG_INFINITY;
                let started = Instant::now();
                let summary = index
                    .try_search_streaming_controlled(
                        q,
                        options,
                        |b: &VectorStreamBatch<'_>| {
                            for (&slot, &score) in b.slots.iter().zip(b.scores) {
                                if slot < 0 {
                                    continue;
                                }
                                got.push((slot as u64, score));
                                // Order-preserving bits of a non-negative-first
                                // f32, for a min-heap of the k best scores.
                                let bits = score.to_bits();
                                let key = if bits >> 31 == 0 {
                                    bits | 1 << 31
                                } else {
                                    !bits
                                };
                                top.push(Reverse(key));
                                if top.len() > k {
                                    top.pop();
                                }
                            }
                            if cutoff && top.len() == k {
                                let key = top.peek().unwrap().0;
                                let bits = if key >> 31 == 1 {
                                    key & !(1 << 31)
                                } else {
                                    !key
                                };
                                let kth = f32::from_bits(bits).next_down();
                                if kth > floor {
                                    floor = kth;
                                    return VectorStreamControl::RaiseFloor(kth);
                                }
                            }
                            VectorStreamControl::Continue
                        },
                        || VectorStreamControl::Continue,
                    )
                    .unwrap();
                ways[w].ms += started.elapsed().as_secs_f64() * 1e3;
                got.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
                got.dedup_by_key(|r| r.0);
                got.truncate(k);
                let mut ids: Vec<u64> = got.iter().map(|r| r.0).collect();
                ways[w].rows += summary.units_scanned as f64;
                ways[w].recall += recall(&ids);
                ids.sort_unstable();
                if ids != plain_ids {
                    ways[w].differs += 1;
                }
            }
        }
        let n = queries_n as f64;
        for (name, way) in ["plain", "stream", "stream+cutoff"].iter().zip(&ways) {
            println!(
                "{k} | {name} | {:.0} | {:.4} | {:.2} | {}",
                way.rows / n,
                way.recall / n,
                way.ms / n,
                way.differs
            );
        }
    }
}
