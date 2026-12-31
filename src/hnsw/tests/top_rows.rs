//! A stream told how many rows its reader keeps leaves out rows that cannot
//! be among them, and nothing else: the reader's best rows are the ones a
//! stream that sends every row gives it, ties included, whatever live floors
//! arrive, and the walk does the same work.

use super::live_floor::{segmented_shard, stream, top_scores, Streamed, SCHEDULES};
use super::*;
use crate::vector::FloorPruneSpec;

const DIM: usize = 24;
const ROWS: usize = 1_200;
const KEPT: usize = 10;
const DEPTH: usize = 32;

/// Every row a reader that keeps the best `KEPT` can have among them: the
/// rows at or over the `KEPT`-th best score.
fn best(streamed: &Streamed) -> Vec<(i64, u32)> {
    let mut rows: Vec<(i64, f32)> = (streamed.emitted.iter())
        .map(|(&slot, &bits)| (slot, f32::from_bits(bits)))
        .collect();
    rows.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    let kth = rows.get(KEPT - 1).map_or(f32::NEG_INFINITY, |row| row.1);
    rows.retain(|row| row.1 >= kth);
    rows.into_iter()
        .map(|(slot, s)| (slot, s.to_bits()))
        .collect()
}

/// Compare the two streams without a live floor and under seeded ones no
/// higher than the reader's `KEPT`-th best, as a coordinator sends them.
/// Returns the rows left out.
fn leaves_out_only_useless_rows(
    provider: &impl VectorProvider,
    query: &[f32],
    options: impl Fn() -> VectorSearchOptions<'static>,
    rng: &mut Rng,
) -> usize {
    let every = stream(provider, query, options(), None);
    let want = best(&every);
    let kth = f32::from_bits(want[KEPT - 1].1);
    let mut floors = top_scores(&every);
    floors.retain(|floor| *floor <= kth);
    let asked = || options().with_top_rows(KEPT);
    let mut runs = vec![stream(provider, query, asked(), None)];
    for _ in 0..SCHEDULES {
        runs.push(stream(provider, query, asked(), Some((&floors, rng))));
    }
    for run in &runs {
        assert_eq!(best(run), want, "last floor {}", run.last_floor);
        assert_eq!(run.summary.units_scanned, every.summary.units_scanned);
        assert_eq!(run.summary.floor_pruned, every.summary.floor_pruned);
        let kth = |run: &Streamed| run.summary.local_kth.map(f32::to_bits);
        assert_eq!(kth(run), kth(&every));
        for (slot, bits) in &run.emitted {
            assert_eq!(every.emitted.get(slot), Some(bits), "row {slot}");
        }
    }
    every.emitted.len() - runs[0].emitted.len()
}

fn walking() -> VectorSearchOptions<'static> {
    VectorSearchOptions::new().with_candidate_depth(DEPTH)
}

/// Pruning, with a local floor of another rank than the reader's.
fn pruning() -> VectorSearchOptions<'static> {
    pruning_at(2 * KEPT)
}

/// Pruning, with a local floor of the reader's own rank.
fn pruning_at_the_readers_rank() -> VectorSearchOptions<'static> {
    pruning_at(KEPT)
}

fn pruning_at(floor_k: usize) -> VectorSearchOptions<'static> {
    walking().with_floor_prune(FloorPruneSpec {
        enabled: true,
        floor_k,
        share_ppm: 1_000_000,
        greediness_ppm: 1_000_000,
        clamp_min: 1,
    })
}

/// Every vector three times, so that scores tie, also at the last row kept.
fn tripled() -> (Vec<f32>, Vec<f32>) {
    let (vectors, queries) = corpus_with_queries(ROWS / 3, 8, DIM, 0x5630);
    (vectors.repeat(3), queries)
}

#[test]
fn a_graph_walk_leaves_out_only_rows_under_the_last_one_kept() {
    let (vectors, queries) = tripled();
    let index = built(&vectors, DIM, BuildMode::FixedOrder);
    let mut rng = Rng(0x5631);
    let (mut left_out, mut ties) = (0, 0);
    for query in queries.as_chunks::<DIM>().0 {
        for options in [walking, pruning, pruning_at_the_readers_rank] {
            left_out += leaves_out_only_useless_rows(&index, query, options, &mut rng);
        }
        ties += best(&stream(&index, query, walking(), None)).len() - KEPT;
    }
    assert!(left_out > 0, "every row left, so nothing was tested");
    assert!(ties > 0, "no row tied with the last one kept");
}

#[test]
fn an_enumerated_stream_leaves_out_only_rows_under_the_last_one_kept() {
    let (vectors, queries) = tripled();
    let mut tail = HnswIndex::new(DIM, config(BuildMode::FixedOrder)).unwrap();
    tail.add(&vectors, DIM).unwrap();
    assert!(!tail.is_graph_linked(), "an unlinked tail enumerates");
    let mut rng = Rng(0x5632);
    for query in queries.as_chunks::<DIM>().0 {
        for options in [walking, pruning, pruning_at_the_readers_rank] {
            let left_out = leaves_out_only_useless_rows(&tail, query, options, &mut rng);
            assert!(left_out > ROWS / 2, "{left_out} of {ROWS} rows left out");
        }
    }
}

#[test]
fn every_segment_sends_the_rows_that_may_be_kept() {
    let (provider, queries, dir) = segmented_shard("top-rows");
    let mut rng = Rng(0x5633);
    let mut left_out = 0;
    for query in queries.as_chunks::<DIM>().0 {
        for options in [walking, pruning, pruning_at_the_readers_rank] {
            left_out += leaves_out_only_useless_rows(&provider, query, options, &mut rng);
        }
    }
    assert!(left_out > 0, "every row left, so nothing was tested");
    std::fs::remove_dir_all(&dir).unwrap();
}
