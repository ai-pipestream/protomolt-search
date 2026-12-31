//! Rows ruled out by their first part alone: only rows that cannot reach the
//! score they need, whatever their norms, and enough of them to be worth it
//! where the first dimensions hold most of the norm.

use super::super::graph::FirstPart;
use super::live_floor::stream;
use super::*;

const ROWS: usize = 6_000;
const CHUNK: usize = 64;

/// Rows whose dimensions fade by `fade` from each to the next, at lengths
/// from a thousandth to a thousand, a few of them zero or subnormal.
fn fading(rows: usize, dim: usize, fade: f32, seed: u64) -> Vec<f32> {
    let mut rng = Rng(seed);
    let mut vectors = Vec::with_capacity(rows * dim);
    for row in 0..rows {
        let length = match row % 50 {
            0 => 0.0,
            1 => 1e-40,
            2 => 1e-20,
            3 => 1e-3,
            4 => 1e3,
            _ => 1.0,
        };
        vectors.extend((0..dim).map(|at| length * fade.powi(at as i32) * rng.normal()));
    }
    vectors
}

fn unbuilt(vectors: &[f32], dim: usize) -> HnswIndex {
    let mut index = HnswIndex::new(dim, config(BuildMode::FixedOrder)).unwrap();
    index.add(vectors, dim).unwrap();
    index
}

/// The rows of a pass at `bar` that were left to score whole.
fn left(index: &HnswIndex, query: &[f32], bar: f64) -> Vec<u32> {
    let mut first_part = FirstPart::new(query, index.slack_per_norm(query));
    let mut left = Vec::new();
    with_view!(index, |view| {
        for start in (0..index.len() as u32).step_by(CHUNK) {
            let mut chunk: Vec<u32> = (start..index.len() as u32).take(CHUNK).collect();
            let possible = first_part.keep_possible(&view, &mut chunk, Some(bar));
            left.extend_from_slice(&chunk[..possible]);
        }
    });
    left
}

#[test]
fn only_rows_that_cannot_reach_the_score_are_ruled_out() {
    for (dim, fade) in [(64, 0.97), (100, 0.97), (256, 0.99), (256, 1.0)] {
        let vectors = fading(ROWS, dim, fade, 7);
        check_ruled_out(&vectors, dim, &fading(56, dim, fade, 8));
    }
}

/// Rows so short that the squares their norms sum underflow.
#[test]
fn rows_with_underflowing_norms_are_ruled_out_only_below_the_score() {
    let dim = 128;
    for length in [1e-18, 1e-20, 1e-22] {
        let mut rng = Rng(9);
        let vectors: Vec<f32> = (0..ROWS * dim).map(|_| length * rng.normal()).collect();
        check_ruled_out(&vectors, dim, &fading(16, dim, 1.0, 8));
    }
}

fn check_ruled_out(vectors: &[f32], dim: usize, queries: &[f32]) {
    let index = unbuilt(vectors, dim);
    for query in queries.chunks_exact(dim) {
        let mut scores: Vec<f32> = (vectors.chunks_exact(dim))
            .map(|row| crate::exact_vectors::dot(row, query))
            .collect();
        let by_row = scores.clone();
        scores.sort_by(|a, b| b.total_cmp(a));
        for rank in [0, 9, 99, 2_000, ROWS - 1] {
            let bar = scores[rank];
            let left = left(&index, query, f64::from(bar));
            let mut left = left.into_iter().peekable();
            for (row, score) in (0u32..).zip(&by_row) {
                let was_left = left.next_if_eq(&row).is_some();
                assert!(was_left || *score < bar, "dim {dim}, row {row}, {score}");
            }
        }
    }
}

#[test]
fn most_rows_are_ruled_out_where_the_first_dimensions_weigh_most() {
    let dim = 128;
    for (fade, most) in [(0.95, ROWS / 10), (1.0, ROWS)] {
        let vectors = fading(ROWS, dim, fade, 7);
        let index = unbuilt(&vectors, dim);
        let query = &fading(56, dim, fade, 8)[10 * dim..11 * dim];
        let tenth = exact_top(&vectors, dim, query, 400).pop().unwrap() as usize;
        let bar = crate::exact_vectors::dot(&vectors[tenth * dim..][..dim], query);
        let left = left(&index, query, f64::from(bar));
        // Rows without a usable norm are always scored whole.
        let left = with_view!(index, |view| {
            let with_norm = left
                .iter()
                .filter(|row| view.inv_norm[**row as usize] > 0.0);
            with_norm.count()
        });
        assert!((400..=most).contains(&left), "fade {fade}: {left} left");
    }
}

/// Enumerating gives the scalar scorer's best rows bit for bit, at once and
/// streamed, whether or not the first part rules rows out.
#[test]
fn an_enumeration_that_rules_rows_out_stays_exact() {
    for (dim, fade) in [(96, 0.95), (96, 1.0), (256, 0.98)] {
        let vectors = fading(ROWS, dim, fade, 21);
        let index = unbuilt(&vectors, dim);
        let allow: Vec<bool> = (0..ROWS).map(|row| row % 7 != 3).collect();
        for query in fading(12, dim, fade, 22).chunks_exact(dim).skip(4) {
            let truth = exact_top_masked(&vectors, dim, query, &allow, 40);
            let options = || {
                VectorSearchOptions::new()
                    .with_mask(&allow)
                    .with_candidate_depth(40)
            };
            let (hits, answer) = index.search_with_stats(query, 40, 40, options()).unwrap();
            assert_eq!(
                answer.stats.scored,
                allow.iter().filter(|a| **a).count() as u64
            );
            let bits = |hits: &[(u32, f32)]| -> Vec<(u32, u32)> {
                hits.iter().map(|(row, s)| (*row, s.to_bits())).collect()
            };
            assert_eq!(bits(&hits), bits(&truth), "dim {dim}, fade {fade}");
            let streamed = stream(&index, query, options().with_top_rows(40), None);
            assert_eq!(streamed.summary.units_scanned as u64, answer.stats.scored);
            for (row, score) in bits(&truth) {
                assert_eq!(streamed.emitted.get(&i64::from(row)), Some(&score));
            }
        }
    }
}
