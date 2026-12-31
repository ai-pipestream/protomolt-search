//! The rows of a wide beam that are scored a second time: all that can be
//! among the best `k`, and hardly any more.

use super::super::graph::Scored;
use super::*;

const DIM: usize = 64;
const ROWS: usize = 1_500;
const K: usize = 20;

/// Rows around one center, `apart` from it: at a ten-millionth their scores
/// differ by rounding alone, and the kernel's order is not the scalar one.
fn around_one_center(rows: usize, apart: f32, seed: u64) -> Vec<f32> {
    let mut rng = Rng(seed);
    let center: Vec<f32> = (0..DIM).map(|_| rng.normal()).collect();
    (0..rows)
        .flat_map(|_| {
            let row: Vec<f32> = center.iter().map(|c| c + apart * rng.normal()).collect();
            row
        })
        .collect()
}

fn scalar_top(vectors: &[f32], query: &[f32]) -> Vec<(u32, u32)> {
    let score = |row: &[f32]| crate::exact_vectors::dot(row, query);
    let mut all: Vec<(u32, f32)> = (0..)
        .zip(vectors.as_chunks::<DIM>().0.iter().map(|row| score(row)))
        .collect();
    all.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    all[..K]
        .iter()
        .map(|(row, s)| (*row, s.to_bits()))
        .collect()
}

/// A beam that holds every row answers with the scalar scorer's best rows bit
/// for bit, also where the kernel puts them behind others.
#[test]
fn a_wide_beam_answers_with_the_scalar_best_rows() {
    let mut behind = 0;
    for apart in [1e-7, 1e-6, 0.3] {
        let vectors = around_one_center(ROWS, apart, 11);
        let index = built(&vectors, DIM, BuildMode::FixedOrder);
        for query in around_one_center(12, 0.5, 12).as_chunks::<DIM>().0 {
            let truth = scalar_top(&vectors, query);
            let options = VectorSearchOptions::new();
            let (hits, answer) = index.search_with_stats(query, K, ROWS, options).unwrap();
            assert!(answer.stats.scored as usize >= ROWS);
            let hits: Vec<_> = hits.iter().map(|(row, s)| (*row, s.to_bits())).collect();
            assert_eq!(hits, truth, "{apart} apart");
            let first = &by_kernel(&index, query)[..K];
            let missed = |row: &u32| first.iter().all(|kept| kept.node != *row);
            behind += truth.iter().filter(|(row, _)| missed(row)).count();
        }
    }
    assert!(
        behind > 0,
        "no query put a best row behind the kernel's first"
    );
}

fn by_kernel(index: &HnswIndex, query: &[f32]) -> Vec<Scored> {
    let mut rows: Vec<Scored> = with_view!(index, |view| {
        let row = |node| Scored {
            score: view.kernel.dot(query, view.row(node)),
            node,
        };
        (0..index.len() as u32).map(row).collect()
    });
    rows.sort_by(|a, b| b.cmp(a));
    rows
}

/// Where scores are as far apart as embeddings' are, the rows past the best
/// `k` are dropped unread, but for the few that rounding could lift.
#[test]
fn rows_that_cannot_be_among_the_best_are_not_scored_again() {
    let vectors = around_one_center(ROWS, 0.3, 11);
    let index = built(&vectors, DIM, BuildMode::FixedOrder);
    for query in around_one_center(12, 0.5, 12).as_chunks::<DIM>().0 {
        let mut best = by_kernel(&index, query);
        let mut spare = best.split_off(K);
        let row = |node: u32| &vectors[node as usize * DIM..][..DIM];
        let score = |hit: &Scored| crate::exact_vectors::dot(row(hit.node), query);
        let best: Vec<(u32, f32)> = best.iter().map(|hit| (hit.node, score(hit))).collect();
        index.keep_contenders(query, &best, &mut spare);
        assert!(spare.len() <= 5, "{} rows left", spare.len());
    }
}
