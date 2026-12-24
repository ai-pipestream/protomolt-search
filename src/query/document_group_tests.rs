//! One document-mode group: pool checks, added chunks, order and flags.

use std::collections::HashMap;

use super::{complete, Expanded};
use crate::pb::{DocumentChunkOrder, QueryGroup, QueryHit};
use tonic::Code;

fn pool_hit(doc_id: u64, score: f32) -> QueryHit {
    QueryHit {
        doc_id,
        score,
        rank: 1,
        ..Default::default()
    }
}

/// The expansion of a document every shard answered for.
fn whole(chunks: &[(u64, u32)]) -> Expanded<'_> {
    Expanded {
        chunks,
        whole: true,
    }
}

fn group(pool: Vec<QueryHit>) -> QueryGroup {
    QueryGroup {
        hits: pool,
        ..Default::default()
    }
}

fn scores(pairs: &[(u64, f32)]) -> HashMap<u64, f32> {
    pairs.iter().copied().collect()
}

fn listed(group: &QueryGroup) -> Vec<(u64, u32, bool)> {
    group
        .hits
        .iter()
        .map(|h| (h.doc_id, h.rank, h.in_pool))
        .collect()
}

#[test]
fn chunks_outside_the_pool_join_in_score_order_and_unscored_ones_last() {
    let mut g = group(vec![pool_hit(4, 0.9)]);
    let chunks = [(2, 30), (4, 10), (7, 20), (9, 0)];
    let s = scores(&[(4, 0.9), (2, 0.5), (7, 0.5)]);
    complete(
        &mut g,
        1,
        whole(&chunks),
        &s,
        DocumentChunkOrder::Score,
        "d",
    )
    .unwrap();
    assert_eq!(
        listed(&g),
        vec![(4, 1, true), (2, 2, false), (7, 3, false), (9, 4, false)]
    );
    assert_eq!(g.document_chunks, 4);
    assert!(g.complete && !g.pool_missed_best_chunk);
    assert_eq!(g.best_chunk_score, 0.9);
    assert_eq!(g.hits[1].signals.len(), 1);
    assert_eq!(g.hits[1].matched, vec!["d".to_string()]);
    assert!(g.hits[3].signals.is_empty() && g.hits[3].matched.is_empty());
    assert_eq!(g.hits[3].score, 0.0);
}

#[test]
fn position_order_follows_span_starts_then_doc_ids() {
    let mut g = group(vec![pool_hit(4, 0.9)]);
    let chunks = [(2, 30), (4, 10), (7, 10), (9, 0)];
    let s = scores(&[(4, 0.9)]);
    complete(
        &mut g,
        1,
        whole(&chunks),
        &s,
        DocumentChunkOrder::Position,
        "d",
    )
    .unwrap();
    let ids: Vec<u64> = g.hits.iter().map(|h| h.doc_id).collect();
    assert_eq!(ids, vec![9, 4, 7, 2]);
}

#[test]
fn a_better_chunk_outside_the_pool_is_flagged_and_leads_in_score_order() {
    let mut g = group(vec![pool_hit(4, 0.5)]);
    let s = scores(&[(4, 0.5), (8, 0.7)]);
    complete(
        &mut g,
        1,
        whole(&[(4, 0), (8, 0)]),
        &s,
        DocumentChunkOrder::Score,
        "d",
    )
    .unwrap();
    assert!(g.pool_missed_best_chunk);
    assert_eq!(g.hits[0].doc_id, 8);
    assert_eq!(g.best_chunk_score, 0.7);
    // An equal score with a lower doc id also sorts before the representative.
    let mut g = group(vec![pool_hit(4, 0.5)]);
    let s = scores(&[(4, 0.5), (3, 0.5)]);
    complete(
        &mut g,
        1,
        whole(&[(3, 0), (4, 0)]),
        &s,
        DocumentChunkOrder::Score,
        "d",
    )
    .unwrap();
    assert!(g.pool_missed_best_chunk);
    // An equal score with a higher doc id does not.
    let mut g = group(vec![pool_hit(4, 0.5)]);
    let s = scores(&[(4, 0.5), (5, 0.5)]);
    complete(
        &mut g,
        1,
        whole(&[(4, 0), (5, 0)]),
        &s,
        DocumentChunkOrder::Score,
        "d",
    )
    .unwrap();
    assert!(!g.pool_missed_best_chunk);
}

#[test]
fn a_document_with_no_chunks_is_refused() {
    let mut g = group(vec![pool_hit(4, 0.5)]);
    let status = complete(
        &mut g,
        7,
        whole(&[]),
        &scores(&[]),
        DocumentChunkOrder::Score,
        "d",
    )
    .unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(status
        .message()
        .contains("document 7 came back with no admitted chunks"));
}

#[test]
fn a_pool_chunk_the_expansion_does_not_list_is_refused() {
    let mut g = group(vec![pool_hit(4, 0.5)]);
    let status = complete(
        &mut g,
        7,
        whole(&[(5, 0)]),
        &scores(&[(4, 0.5), (5, 0.1)]),
        DocumentChunkOrder::Score,
        "d",
    )
    .unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(status.message().contains("pool chunk 4 of document 7"));
}

#[test]
fn a_pool_chunk_the_scorer_scores_differently_is_refused() {
    for rescored in [None, Some(0.4999)] {
        let mut g = group(vec![pool_hit(4, 0.5)]);
        let s: HashMap<u64, f32> = rescored.map(|score| (4, score)).into_iter().collect();
        let status = complete(
            &mut g,
            7,
            whole(&[(4, 0)]),
            &s,
            DocumentChunkOrder::Score,
            "d",
        )
        .unwrap_err();
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert!(status.message().contains("different score"), "{status:?}");
    }
}

#[test]
fn a_document_read_without_a_lost_shard_is_incomplete() {
    let mut g = group(vec![pool_hit(9, 0.95)]);
    let expanded = Expanded {
        chunks: &[(2, 10), (9, 0)],
        whole: false,
    };
    let s = scores(&[(2, 0.4), (9, 0.95)]);
    complete(&mut g, 1, expanded, &s, DocumentChunkOrder::Position, "d").unwrap();
    assert_eq!(listed(&g), vec![(9, 1, true), (2, 2, false)]);
    assert!(!g.complete);
    assert_eq!(g.document_chunks, 2);
}
