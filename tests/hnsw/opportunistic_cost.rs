//! Not a test of behavior: what the opportunistic phase past a walk's
//! deterministic end costs one shard. Shard 0 of eight equal 25,000-row
//! shards walks under the seeded cap the whole fleet would measure (just
//! under the exact global k-th), streamed at depth k as the main pass
//! runs it, with no opportunistic phase and with bounds of 8 and 32
//! expansions. Prints, per k, the mean wall time, expansions, rows scored,
//! deterministic rows and opportunistic rows per query, and checks that the
//! deterministic rows are bit-identical in every run. One shard on one
//! machine, not a fleet measurement.
//! `cargo test --release --test hnsw opportunistic_cost -- --ignored --nocapture --test-threads=1`

use super::*;
use pipestream_search::vector::{
    FloorPruneSpec, VectorSearchOptions, VectorStreamBatch, VectorStreamControl,
};
use std::collections::BTreeMap;
use std::time::Instant;

const N_SHARDS: usize = 8;
const ROWS: usize = 25_000;
const QUERIES: usize = 24;
const KS: [usize; 3] = [10, 1_000, 10_000];
const BOUNDS: [Option<usize>; 3] = [None, Some(8), Some(32)];

/// One streamed walk: its deterministic rows, how many rows came tagged,
/// its expansions (control polls), rows scored and wall time.
struct Walked {
    rows: BTreeMap<i64, u32>,
    opportunistic: usize,
    polls: usize,
    scored: usize,
    micros: f64,
}

fn walk(index: &VectorIndex, query: &[f32], k: usize, cap: f32, bound: Option<usize>) -> Walked {
    let spec = FloorPruneSpec {
        enabled: true,
        floor_k: k,
        share_ppm: 1_000_000 / N_SHARDS as u32,
        greediness_ppm: 1_000_000,
        clamp_min: 1,
    };
    let mut options = VectorSearchOptions::new()
        .with_candidate_depth(k)
        .with_floor_prune(spec)
        .with_prune_floor(cap);
    if let Some(hops) = bound {
        options = options.with_opportunistic_hops(hops);
    }
    let mut rows = BTreeMap::new();
    let mut opportunistic = 0;
    let mut polls = 0;
    let started = Instant::now();
    let summary = index
        .try_search_streaming_controlled(
            query,
            options,
            |batch: &VectorStreamBatch<'_>| {
                if batch.opportunistic {
                    opportunistic += batch.slots.len();
                } else {
                    for (&slot, &score) in batch.slots.iter().zip(batch.scores) {
                        rows.insert(slot, score.to_bits());
                    }
                }
                VectorStreamControl::Continue
            },
            || {
                polls += 1;
                VectorStreamControl::Continue
            },
        )
        .unwrap();
    let micros = started.elapsed().as_secs_f64() * 1e6;
    assert!(summary.completed);
    Walked {
        rows,
        opportunistic,
        polls,
        scored: summary.units_scanned,
        micros,
    }
}

/// Just under the exact k-th best score over every shard's rows.
fn fleet_cap(corpus: &[f32], query: &[f32], k: usize) -> f32 {
    let mut scores: Vec<f32> = corpus
        .as_chunks::<DIM>()
        .0
        .iter()
        .map(|row| row.iter().zip(query).map(|(a, b)| a * b).sum())
        .collect();
    scores.sort_by(|a, b| b.total_cmp(a));
    scores[k - 1].next_down()
}

#[test]
#[ignore = "a measurement, run by hand"]
fn opportunistic_cost() {
    let corpus = unit_vectors(N_SHARDS * ROWS, DIM, 0x0BB0_2520);
    let mut index = fixtures::graph_index();
    index.add(&corpus[..ROWS * DIM], DIM).unwrap();
    index.prepare().unwrap();
    let queries = unit_vectors(QUERIES, DIM, 0x0BB0_2521);
    println!("k | bound | ms/query | expansions | rows scored | det rows | opportunistic rows");
    for k in KS {
        let caps: Vec<f32> = queries
            .as_chunks::<DIM>()
            .0
            .iter()
            .map(|q| fleet_cap(&corpus, q, k))
            .collect();
        let mut baseline: Vec<BTreeMap<i64, u32>> = Vec::new();
        for bound in BOUNDS {
            // One warm-up pass, then the measured one.
            for (q, cap) in queries.as_chunks::<DIM>().0.iter().zip(&caps) {
                walk(&index, q, k, *cap, bound);
            }
            let (mut micros, mut polls, mut scored, mut det, mut opp) = (0.0, 0, 0, 0, 0);
            for (i, (q, cap)) in queries.as_chunks::<DIM>().0.iter().zip(&caps).enumerate() {
                let run = walk(&index, q, k, *cap, bound);
                match bound {
                    None => baseline.push(run.rows.clone()),
                    Some(_) => assert_eq!(run.rows, baseline[i], "k {k} query {i}"),
                }
                micros += run.micros;
                polls += run.polls;
                scored += run.scored;
                det += run.rows.len();
                opp += run.opportunistic;
            }
            let n = QUERIES as f64;
            println!(
                "{k} | {bound:?} | {:.3} | {:.1} | {:.0} | {:.1} | {:.1}",
                micros / n / 1000.0,
                polls as f64 / n,
                scored as f64 / n,
                det as f64 / n,
                opp as f64 / n,
            );
        }
    }
}
