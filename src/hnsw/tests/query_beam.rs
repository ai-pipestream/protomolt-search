//! How many candidates a query keeps past the rows it was asked for.

use super::super::EF_FLOOR;
use super::*;

const DIM: usize = 24;
const K: usize = 10;
const ROWS: usize = 10_000;
/// 0.4 times the square root of `ROWS`.
const SPARE: usize = 40;

/// A spare that grows with the index is kept beside the rows asked for,
/// whether they are asked for as `k` or as a depth, unary or streamed; the
/// summary names the beam, and a few rows are never searched for with fewer
/// than `EF_FLOOR` candidates. A walk that did not settle has doubled that.
#[test]
fn a_query_keeps_spare_candidates_that_grow_with_the_index() {
    let (vectors, queries) = corpus_with_queries(ROWS, 1, DIM, 0x0562);
    let index = built(&vectors, DIM, BuildMode::FixedOrder);
    let small = built(&vectors[..400 * DIM], DIM, BuildMode::FixedOrder);
    let new = VectorSearchOptions::new;
    let unary = |index: &HnswIndex, k, options| {
        let parts = index.search(&queries, k, options).unwrap().parts;
        (parts.widest_beam >> parts.beam_doublings) as usize
    };
    assert_eq!(unary(&index, 10, new()), 10 + SPARE);
    assert_eq!(unary(&index, 1_000, new()), 1_000 + SPARE);
    let deeper = new().with_candidate_depth(200);
    assert_eq!(unary(&index, 10, deeper), 200 + SPARE);
    assert_eq!(unary(&small, 1, new()), EF_FLOOR);
    assert_eq!(unary(&small, 20, new()), 20 + 8);

    let mut streamed = Vec::new();
    let summary = index
        .search_streaming_controlled(
            &queries,
            new().with_candidate_depth(10).with_top_rows(10),
            &mut |batch| {
                streamed.extend(batch.scores.iter().copied().zip(batch.slots.to_vec()));
                VectorStreamControl::Continue
            },
            &mut || VectorStreamControl::Continue,
        )
        .unwrap();
    assert_eq!(summary.parts.widest_beam as usize, 10 + SPARE);
    streamed.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
    streamed.truncate(10);
    let results = index.search(&queries, 10, new()).unwrap();
    let slots: Vec<i64> = streamed.iter().map(|&(_, slot)| slot).collect();
    assert_eq!(slots, results.slots_for_query(0));
}

/// The spare finds rows a beam as wide as `k` misses.
#[test]
fn the_spare_finds_rows_a_beam_of_k_misses() {
    const QUERIES: usize = 50;
    let (vectors, queries) = corpus_with_queries(ROWS, QUERIES, DIM, 0x1562);
    let index = built(&vectors, DIM, BuildMode::FixedOrder);
    let (mut narrow, mut spared) = (0, 0);
    for query in queries.as_chunks::<DIM>().0 {
        let best = exact_top(&vectors, DIM, query, K);
        let found = |slots: &[i64]| {
            let kept = best.iter().filter(|&&row| slots.contains(&i64::from(row)));
            kept.count()
        };
        let new = VectorSearchOptions::new;
        let at_k = index.search_with_stats(query, K, K, new()).unwrap().0;
        let at_k: Vec<i64> = at_k.iter().map(|&(row, _)| i64::from(row)).collect();
        narrow += found(&at_k);
        let results = index.search(query, K, new()).unwrap();
        spared += found(results.slots_for_query(0));
    }
    let asked = QUERIES * K;
    assert!(spared > narrow, "{spared} against {narrow} of {asked}");
    assert!(spared * 100 >= asked * 98, "{spared} of {asked}");
}

/// A beam named in place of `k` sets the walk's width, narrower or wider
/// than `k`, with the spare beside it; the answer still holds `k` slots.
#[test]
fn a_named_beam_replaces_k_as_the_walk_width() {
    let (vectors, queries) = corpus_with_queries(ROWS, 1, DIM, 0x2562);
    let index = built(&vectors, DIM, BuildMode::FixedOrder);
    let mut narrow = VectorSearchOptions::new();
    narrow.beam = Some(25);
    let results = index.search(&queries, 1_000, narrow).unwrap();
    assert_eq!(results.parts.widest_beam as usize, 25 + SPARE);
    assert_eq!(results.result_count, 1_000);
    let found = results
        .slots_for_query(0)
        .iter()
        .filter(|&&s| s >= 0)
        .count();
    assert!(
        found <= 25 + SPARE,
        "{found} rows from a beam of {}",
        25 + SPARE
    );
    let mut wide = VectorSearchOptions::new();
    wide.beam = Some(300);
    let results = index.search(&queries, K, wide).unwrap();
    assert_eq!(results.parts.widest_beam as usize, 300 + SPARE);
}
