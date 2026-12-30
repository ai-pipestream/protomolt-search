//! The one bound on the kernel's error that a stream holds every row to
//! covers the longest row of the index, however late that row came.

use super::live_floor::stream;
use super::*;
use crate::exact_vectors::dot;

const DIM: usize = 24;

/// Every row's kernel score is within the slack of its scalar score.
fn slack_covers_every_row(index: &HnswIndex, vectors: &[f32], query: &[f32]) {
    let slack = index.kernel_slack(query);
    for row in vectors.as_chunks::<DIM>().0 {
        let (kernel, scalar) = (index.kernel.dot(row, query), dot(row, query));
        let error = (f64::from(kernel) - f64::from(scalar)).abs();
        assert!(error <= slack, "{kernel} and {scalar}, slack {slack}");
    }
}

#[test]
fn a_longer_row_that_comes_later_widens_the_slack() {
    let (vectors, queries) = corpus_with_queries(400, 4, DIM, 0x5640);
    let longer: Vec<f32> = vectors[..40 * DIM].iter().map(|x| x * 1e4).collect();
    let mut index = HnswIndex::new(DIM, config(BuildMode::FixedOrder)).unwrap();
    index.add(&vectors, DIM).unwrap();
    let query = &queries[..DIM];
    let before = index.kernel_slack(query);
    slack_covers_every_row(&index, &vectors, query);
    index.add(&longer, DIM).unwrap();
    let after = index.kernel_slack(query);
    assert!(after > 1e3 * before, "{before} grew to {after}");
    slack_covers_every_row(&index, &longer, query);
    index.prepare().unwrap();
    assert_eq!(index.kernel_slack(query), after, "linked and put in order");
}

/// Rows added after a search and then put in order before the next one may
/// land among the rows the bound already knew: the bound is read anew.
#[test]
fn a_longer_row_put_in_order_before_the_next_search_widens_the_slack() {
    let (vectors, queries) = corpus_with_queries(400, 4, DIM, 0x5643);
    let longer: Vec<f32> = vectors[..40 * DIM].iter().map(|x| x * 1e4).collect();
    let ordered = HnswConfig {
        locality_order: crate::hnsw::config::LocalityOrder::Rcm,
        ..config(BuildMode::FixedOrder)
    };
    let mut index = HnswIndex::new(DIM, ordered).unwrap();
    index.add(&vectors, DIM).unwrap();
    let query = &queries[..DIM];
    let before = index.kernel_slack(query);
    index.add(&longer, DIM).unwrap();
    index.prepare().unwrap();
    let after = index.kernel_slack(query);
    assert!(after > 1e3 * before, "{before} grew to {after}");
    slack_covers_every_row(&index, &longer, query);
}

/// The same when a compaction puts the rows in order across segments.
#[test]
fn a_longer_row_put_in_global_order_before_the_next_search_widens_the_slack() {
    let (vectors, queries) = corpus_with_queries(400, 4, DIM, 0x5644);
    let longer: Vec<f32> = vectors[..40 * DIM].iter().map(|x| x * 1e4).collect();
    let ordered = HnswConfig {
        locality_order: crate::hnsw::config::LocalityOrder::Rcm,
        ..config(BuildMode::FixedOrder)
    };
    let mut index = HnswIndex::new(DIM, ordered).unwrap();
    index.add(&vectors, DIM).unwrap();
    let query = &queries[..DIM];
    let before = index.kernel_slack(query);
    index.add(&longer, DIM).unwrap();
    assert_eq!(index.largest_norm.rows_known(), Some(400));
    let order = index.reorder_global_in_place().unwrap();
    assert!(order.is_some(), "the rows were put in another order");
    // The order may leave every longer row at the end, where a bound that
    // went on from the first 400 would still find them: it must forget them.
    assert_eq!(
        index.largest_norm.rows_known(),
        None,
        "the bound is read anew"
    );
    let after = index.kernel_slack(query);
    assert!(after > 1e3 * before, "{before} grew to {after}");
    slack_covers_every_row(&index, &longer, query);
}

#[test]
fn rows_too_short_for_the_kernels_norm_count_with_their_true_one() {
    let query = corpus(1, DIM, 0x5641);
    let mut index = HnswIndex::new(DIM, config(BuildMode::FixedOrder)).unwrap();
    // The square of its norm is less than an f32 holds.
    let row = [1e-25; DIM];
    index.add(&row, DIM).unwrap();
    let expected = index.slack_per_norm(&query) * 1e-25 * (DIM as f64).sqrt();
    let slack = index.kernel_slack(&query);
    assert!((slack / expected - 1.0).abs() < 1e-6, "{slack}");
    slack_covers_every_row(&index, &row, &query);
}

#[test]
fn rows_of_very_different_lengths_all_reach_the_reader() {
    let (mut vectors, queries) = corpus_with_queries(600, 6, DIM, 0x5642);
    for (row, scale) in vectors
        .chunks_mut(DIM)
        .zip([1e-3, 1.0, 30.0].iter().cycle())
    {
        row.iter_mut().for_each(|x| *x *= scale);
    }
    let mut tail = HnswIndex::new(DIM, config(BuildMode::FixedOrder)).unwrap();
    tail.add(&vectors, DIM).unwrap();
    for query in queries.as_chunks::<DIM>().0 {
        let mut want: Vec<(f32, i64)> = (vectors.as_chunks::<DIM>().0.iter().zip(0..))
            .map(|(row, slot)| (dot(row, query), slot))
            .collect();
        want.sort_by(|a, b| b.0.total_cmp(&a.0));
        let options = VectorSearchOptions::new().with_candidate_depth(16);
        let sent = stream(&tail, query, options.with_top_rows(20), None);
        for (score, slot) in &want[..20] {
            assert_eq!(sent.emitted.get(slot), Some(&score.to_bits()), "row {slot}");
        }
    }
}
