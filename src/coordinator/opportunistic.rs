//! Rows a walk found past its deterministic end, on the coordinator's
//! side: kept apart from the top k and its floor while a fan-out collects,
//! and put beside it, tagged, once the fan-out is done.

use super::*;

/// The opportunistic `rows` an answer keeps beside its deterministic top
/// `k`, best first: each once, none that `baseline` already holds and, once
/// `baseline` is full, none that scores below its last row.
pub(super) fn beside(
    baseline: &[ScoredHit],
    k: u32,
    rows: impl IntoIterator<Item = ScoredHit>,
) -> Vec<ScoredHit> {
    let full = baseline.len() >= k as usize;
    let last = baseline.last().filter(|_| full).map(|hit| hit.score);
    let mut held: std::collections::HashSet<u64> =
        baseline.iter().map(|hit| hit.vector_id).collect();
    let mut kept: Vec<ScoredHit> = rows
        .into_iter()
        .filter(|row| last.is_none_or(|last| row.score >= last) && held.insert(row.vector_id))
        .map(|row| ScoredHit {
            opportunistic: true,
            ..row
        })
        .collect();
    kept.sort_by(|a, b| {
        let by_score = b.score.total_cmp(&a.score);
        by_score.then(a.vector_id.cmp(&b.vector_id))
    });
    kept
}

/// The refusal of opportunistic rows from a shard that was not asked for any.
pub(super) fn unasked(shard: impl std::fmt::Display) -> Status {
    Status::internal(format!(
        "shard {shard} sent opportunistic rows for a request that set no bound for them"
    ))
}

/// The one list a `BOUNDED_SHARED` response carries: the deterministic
/// rows in their order, ranked from 1, and the opportunistic rows among
/// them by score, a deterministic row first at an equal score.
pub(super) fn ranked(baseline: Vec<ScoredHit>, extras: Vec<ScoredHit>) -> Vec<ScoredHit> {
    let mut hits = Vec::with_capacity(baseline.len() + extras.len());
    let mut extras = extras.into_iter().peekable();
    for (rank, row) in (1..).zip(baseline) {
        while let Some(extra) = extras.next_if(|extra| extra.score > row.score) {
            hits.push(extra);
        }
        hits.push(ScoredHit {
            baseline_rank: rank,
            ..row
        });
    }
    hits.extend(extras);
    hits
}

#[cfg(test)]
#[path = "opportunistic_tests.rs"]
mod tests;
