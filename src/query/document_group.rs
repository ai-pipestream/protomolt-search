//! One document-mode group: its pool chunks checked against the expansion,
//! the chunks outside the pool added, and all of them ordered.

use std::cmp::Ordering;
use std::collections::HashMap;

use tonic::Status;

use super::document_scorer::ChunkScores;
use crate::pb::{DocumentChunkOrder, QueryGroup, QueryHit};

/// A listed chunk: its hit, lineage span start, and whether it has a
/// score comparable to the pool's.
struct Listed {
    hit: QueryHit,
    span_start: u32,
    scored: bool,
}

/// What expansion read for one document: its admitted chunks from the
/// shards that answered, and whether every shard answered.
pub(super) struct Expanded<'a> {
    /// `(doc_id, span_start)` from the shards that answered.
    pub(super) chunks: &'a [(u64, u32)],
    /// False when a shard was lost: the document may hold chunks no shard
    /// listed, and its group reports `complete` = false.
    pub(super) whole: bool,
}

/// Score descending, ties by doc id: the selection's own order.
fn by_score(a: &QueryHit, b: &QueryHit) -> Ordering {
    b.score.total_cmp(&a.score).then(a.doc_id.cmp(&b.doc_id))
}

/// Rewrites `group` to list every chunk of document `parent`. `chunks` is
/// the expansion (doc id, span start) and `scores` the leaves' scores.
/// Refuses when the expansion misses a pool chunk, or when a leaf scores
/// a pool chunk differently from the selection: either would mean the two
/// phases did not read the same document. Under a fused selection the
/// chunks outside the pool have no comparable score, so the group reports
/// neither a missed best chunk nor a best chunk score.
pub(super) fn complete(
    group: &mut QueryGroup,
    parent: u64,
    expanded: Expanded<'_>,
    scores: &ChunkScores,
    chunk_order: DocumentChunkOrder,
) -> Result<(), Status> {
    let chunks = expanded.chunks;
    if chunks.is_empty() {
        return Err(Status::failed_precondition(format!(
            "document mode: selected document {parent} came back with no admitted chunks"
        )));
    }
    let spans: HashMap<u64, u32> = chunks.iter().copied().collect();
    let pool = std::mem::take(&mut group.hits);
    let representative = pool
        .first()
        .cloned()
        .ok_or_else(|| Status::internal("a collapse group has no representative"))?;
    let mut listed = Vec::with_capacity(chunks.len());
    for mut hit in pool {
        let Some(&span_start) = spans.get(&hit.doc_id) else {
            return Err(Status::failed_precondition(format!(
                "document mode: pool chunk {} of document {parent} is not among its \
                 admitted chunks",
                hit.doc_id
            )));
        };
        scores.check_pool(&hit)?;
        hit.in_pool = true;
        listed.push(Listed {
            hit,
            span_start,
            scored: true,
        });
    }
    let in_pool: std::collections::HashSet<u64> = listed.iter().map(|l| l.hit.doc_id).collect();
    let mut missed = false;
    let mut best = representative.score;
    for &(doc_id, span_start) in chunks {
        if in_pool.contains(&doc_id) {
            continue;
        }
        let (hit, score) = scores.outside_hit(doc_id);
        missed |= score.is_some() && by_score(&hit, &representative) == Ordering::Less;
        best = score.map_or(best, |score| best.max(score));
        listed.push(Listed {
            hit,
            span_start,
            scored: score.is_some(),
        });
    }
    order(&mut listed, chunk_order, scores.fused());
    group.hits = listed
        .into_iter()
        .enumerate()
        .map(|(i, l)| QueryHit {
            rank: (i + 1) as u32,
            ..l.hit
        })
        .collect();
    group.document_chunks = group.hits.len() as u32;
    group.complete = expanded.whole;
    if !scores.fused() {
        group.pool_missed_best_chunk = Some(missed);
        group.best_chunk_score = Some(best);
    }
    Ok(())
}

/// Sorts a document's chunks. A fused selection breaks ties by more than
/// the doc id, so its pool chunks, the only scored ones, keep the order they
/// came in.
fn order(listed: &mut [Listed], order: DocumentChunkOrder, fused: bool) {
    match order {
        DocumentChunkOrder::Position => listed.sort_by(|a, b| {
            a.span_start
                .cmp(&b.span_start)
                .then(a.hit.doc_id.cmp(&b.hit.doc_id))
        }),
        _ => listed.sort_by(|a, b| match (a.scored, b.scored) {
            (true, true) if fused => Ordering::Equal,
            (true, true) => by_score(&a.hit, &b.hit),
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (false, false) => a.hit.doc_id.cmp(&b.hit.doc_id),
        }),
    }
}

#[cfg(test)]
#[path = "document_group_tests.rs"]
mod tests;
