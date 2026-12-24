//! One document-mode group: pool checks, added chunks, order and flags.

use std::collections::HashMap;

use super::{complete, Expanded};
use crate::pb::{DocumentChunkOrder, QueryGroup, QueryHit};
use crate::query::document_scorer::ChunkScores;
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

fn scores(pairs: &[(u64, f32)]) -> ChunkScores {
    ChunkScores::single("d", pairs.iter().copied().collect())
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
    complete(&mut g, 1, whole(&chunks), &s, DocumentChunkOrder::Score).unwrap();
    assert_eq!(
        listed(&g),
        vec![(4, 1, true), (2, 2, false), (7, 3, false), (9, 4, false)]
    );
    assert_eq!(g.document_chunks, 4);
    assert!(g.complete && g.pool_missed_best_chunk == Some(false));
    assert_eq!(g.best_chunk_score, Some(0.9));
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
    complete(&mut g, 1, whole(&chunks), &s, DocumentChunkOrder::Position).unwrap();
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
    )
    .unwrap();
    assert_eq!(g.pool_missed_best_chunk, Some(true));
    assert_eq!(g.hits[0].doc_id, 8);
    assert_eq!(g.best_chunk_score, Some(0.7));
    // An equal score with a lower doc id also sorts before the representative.
    let mut g = group(vec![pool_hit(4, 0.5)]);
    let s = scores(&[(4, 0.5), (3, 0.5)]);
    complete(
        &mut g,
        1,
        whole(&[(3, 0), (4, 0)]),
        &s,
        DocumentChunkOrder::Score,
    )
    .unwrap();
    assert_eq!(g.pool_missed_best_chunk, Some(true));
    // An equal score with a higher doc id does not.
    let mut g = group(vec![pool_hit(4, 0.5)]);
    let s = scores(&[(4, 0.5), (5, 0.5)]);
    complete(
        &mut g,
        1,
        whole(&[(4, 0), (5, 0)]),
        &s,
        DocumentChunkOrder::Score,
    )
    .unwrap();
    assert_eq!(g.pool_missed_best_chunk, Some(false));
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
    )
    .unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(status.message().contains("pool chunk 4 of document 7"));
}

#[test]
fn a_pool_chunk_the_scorer_scores_differently_is_refused() {
    for rescored in [None, Some(0.4999)] {
        let mut g = group(vec![pool_hit(4, 0.5)]);
        let s = ChunkScores::single("d", rescored.map(|score| (4, score)).into_iter().collect());
        let status =
            complete(&mut g, 7, whole(&[(4, 0)]), &s, DocumentChunkOrder::Score).unwrap_err();
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert!(status.message().contains("different score"), "{status:?}");
    }
}

fn signal(id: &str, score: f32) -> crate::pb::QuerySignal {
    crate::pb::QuerySignal {
        id: id.to_string(),
        score,
    }
}

fn leg(pairs: &[(u64, f32)]) -> HashMap<u64, f32> {
    pairs.iter().copied().collect()
}

#[test]
fn a_fused_selection_adds_chunks_with_leg_signals_and_no_score() {
    let mut rep = pool_hit(4, 0.03);
    rep.signals = vec![signal("v", 0.8), signal("t", 2.0)];
    let mut g = group(vec![rep]);
    let s = ChunkScores::hybrid(
        ("v", leg(&[(4, 0.8), (2, 0.95), (9, 0.1)])),
        ("t", leg(&[(4, 2.0), (9, 7.5)])),
    );
    let chunks = [(9, 0), (2, 10), (4, 20), (6, 30)];
    complete(&mut g, 1, whole(&chunks), &s, DocumentChunkOrder::Score).unwrap();
    // The pool chunk leads; the rest follow by doc id, whatever their legs say.
    assert_eq!(
        listed(&g),
        vec![(4, 1, true), (2, 2, false), (6, 3, false), (9, 4, false)]
    );
    assert_eq!(g.hits[0].score, 0.03);
    let outside: Vec<(u64, f32, usize)> = g.hits[1..]
        .iter()
        .map(|h| (h.doc_id, h.score, h.signals.len()))
        .collect();
    assert_eq!(outside, vec![(2, 0.0, 1), (6, 0.0, 0), (9, 0.0, 2)]);
    assert_eq!(g.hits[3].matched, vec!["v".to_string(), "t".to_string()]);
    // Fusion gives a chunk outside the pool no comparable score.
    assert_eq!(g.pool_missed_best_chunk, None);
    assert_eq!(g.best_chunk_score, None);
    assert!(g.complete);
    assert_eq!(g.document_chunks, 4);
}

/// A fused selection puts a chunk of both legs before one of a single leg at
/// the same score, whatever their doc ids: the page's representative leads.
#[test]
fn tied_fused_pool_chunks_keep_the_selections_order() {
    let mut both = pool_hit(29, 0.5);
    both.signals = vec![signal("v", 0.8), signal("t", 2.0)];
    let mut dense = pool_hit(5, 0.5);
    dense.signals = vec![signal("v", 1.0)];
    let mut g = group(vec![both, dense]);
    let s = ChunkScores::hybrid(
        ("v", leg(&[(5, 1.0), (29, 0.8), (3, 0.9)])),
        ("t", leg(&[(29, 2.0)])),
    );
    let chunks = [(3, 0), (5, 10), (29, 20)];
    complete(&mut g, 1, whole(&chunks), &s, DocumentChunkOrder::Score).unwrap();
    assert_eq!(listed(&g), vec![(29, 1, true), (5, 2, true), (3, 3, false)]);
}

#[test]
fn a_fused_pool_chunk_is_checked_leg_by_leg() {
    // Only the legs the selection reported are compared.
    let mut rep = pool_hit(4, 0.03);
    rep.signals = vec![signal("t", 2.0)];
    let mut g = group(vec![rep]);
    let s = ChunkScores::hybrid(("v", leg(&[(4, 0.1)])), ("t", leg(&[(4, 2.0)])));
    complete(
        &mut g,
        1,
        whole(&[(4, 0)]),
        &s,
        DocumentChunkOrder::Position,
    )
    .unwrap();
    for (dense, lexical) in [(Some(0.7999), Some(2.0)), (Some(0.8), None)] {
        let mut rep = pool_hit(4, 0.03);
        rep.signals = vec![signal("v", 0.8), signal("t", 2.0)];
        let mut g = group(vec![rep]);
        let s = ChunkScores::hybrid(
            ("v", dense.map(|d| (4, d)).into_iter().collect()),
            ("t", lexical.map(|l| (4, l)).into_iter().collect()),
        );
        let status =
            complete(&mut g, 1, whole(&[(4, 0)]), &s, DocumentChunkOrder::Score).unwrap_err();
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert!(status.message().contains("different score"), "{status:?}");
    }
    // A signal naming no leg is refused too, and so is a hit with none.
    for signals in [vec![signal("other", 2.0)], Vec::new()] {
        let mut rep = pool_hit(4, 0.03);
        rep.signals = signals;
        let mut g = group(vec![rep]);
        let s = ChunkScores::hybrid(("v", leg(&[(4, 0.8)])), ("t", leg(&[(4, 2.0)])));
        let status =
            complete(&mut g, 1, whole(&[(4, 0)]), &s, DocumentChunkOrder::Score).unwrap_err();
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
    complete(&mut g, 1, expanded, &s, DocumentChunkOrder::Position).unwrap();
    assert_eq!(listed(&g), vec![(9, 1, true), (2, 2, false)]);
    assert!(!g.complete);
    assert_eq!(g.document_chunks, 2);
}
