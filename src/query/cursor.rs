//! Search-after cursors: the token a page mints and the next page
//! resumes from.

use tonic::Status;

use super::refuse;
use crate::pb::{QueryHit, QueryRequest};

/// A search-after boundary: the last returned hit's absolute rank,
/// exact score bits, and doc id. The score-bits equality on resume is
/// the corpus-state check — search here is bitwise deterministic, so a
/// moved score means the corpus changed under the cursor.
pub(super) struct Cursor {
    pub(super) rank: u32,
    pub(super) score_bits: u32,
    /// Sorted boundary: the last hit's sort keys in merge form, one per
    /// sort column. `Some` exactly on tokens minted by a sorted query;
    /// a cursor from one query shape refuses on another.
    pub(super) keys: Option<Vec<crate::sortkeys::Key>>,
    pub(super) doc_id: u64,
}

const CURSOR_PREFIX: &str = "tvq1";
const SORTED_CURSOR_PREFIX: &str = "tvqs2";

impl Cursor {
    pub(super) fn encode(&self) -> String {
        match &self.keys {
            Some(keys) => format!(
                "{SORTED_CURSOR_PREFIX}:{}:{}:{}",
                self.rank,
                crate::sortkeys::encode_keys(keys),
                self.doc_id
            ),
            None => format!(
                "{CURSOR_PREFIX}:{}:{:08x}:{}",
                self.rank, self.score_bits, self.doc_id
            ),
        }
    }

    fn parse(token: &str) -> Result<Self, Status> {
        let bad = || refuse(format!("malformed cursor {token:?}"));
        let mut parts = token.split(':');
        let sorted = match parts.next() {
            Some(p) if p == CURSOR_PREFIX => false,
            Some(p) if p == SORTED_CURSOR_PREFIX => true,
            _ => return Err(bad()),
        };
        let rank: u32 = parts.next().and_then(|p| p.parse().ok()).ok_or_else(bad)?;
        let hex = parts.next().ok_or_else(bad)?;
        let doc_id: u64 = parts.next().and_then(|p| p.parse().ok()).ok_or_else(bad)?;
        if parts.next().is_some() || rank == 0 {
            return Err(bad());
        }
        let (score_bits, keys) = if sorted {
            (0, Some(crate::sortkeys::decode_keys(hex).ok_or_else(bad)?))
        } else {
            (u32::from_str_radix(hex, 16).map_err(|_| bad())?, None)
        };
        Ok(Cursor {
            rank,
            score_bits,
            keys,
            doc_id,
        })
    }

    /// The request's cursor, when it names one. A cursor counts pages of
    /// `k`, so it needs the caller's own `k`.
    pub(super) fn from_request(req: &QueryRequest) -> Result<Option<Self>, Status> {
        if req.cursor.is_empty() {
            return Ok(None);
        }
        if req.k == 0 {
            return Err(refuse("a cursor requires an explicit k"));
        }
        Self::parse(&req.cursor).map(Some)
    }
}

/// What a page does when the row its cursor names is not in the fetched
/// list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Boundary {
    /// The selection is exact, or its order is not the score's alone: a
    /// row that is gone means the corpus changed.
    MustBeThere,
    /// The list is a walk's, in falling order of score. A walk can miss
    /// a row it found before, so the page starts at the row's place.
    MayBeMissed,
}

/// Where the row of `cursor` would stand in `hits`, which lack it: before
/// the first row of a lower score. None when the list is not in falling
/// order of score, or holds another row of exactly that score, which may
/// stand on either side of it.
fn place_of(hits: &[QueryHit], cursor: &Cursor) -> Option<usize> {
    let score = f32::from_bits(cursor.score_bits);
    let falling = hits.is_sorted_by(|a, b| a.score.total_cmp(&b.score).is_ge());
    let at = hits.partition_point(|hit| hit.score.total_cmp(&score).is_gt());
    let alone = hits
        .get(at)
        .is_none_or(|hit| hit.score.to_bits() != cursor.score_bits);
    (falling && alone).then_some(at)
}

/// Where the page after `cursor` starts in the full fetched list, and
/// whether the list lacks the boundary's row. The row must be there with
/// the score the cursor recorded, unless it `MayBeMissed` and has a
/// certain place.
fn resume_index(
    hits: &[QueryHit],
    cursor: &Cursor,
    boundary: Boundary,
) -> Result<(usize, bool), Status> {
    if cursor.keys.is_some() {
        return Err(refuse(
            "this cursor came from a sorted query; the rest of the request must \
             repeat the query that minted it",
        ));
    }
    let Some(i) = hits.iter().position(|h| h.doc_id == cursor.doc_id) else {
        let placed = (boundary == Boundary::MayBeMissed).then(|| place_of(hits, cursor));
        return placed.flatten().map(|at| (at, true)).ok_or_else(|| {
            Status::failed_precondition(format!(
                "cursor boundary doc {} is no longer in the result set; the corpus changed under the cursor — restart from the first page",
                cursor.doc_id
            ))
        });
    };
    if hits[i].score.to_bits() != cursor.score_bits {
        return Err(Status::failed_precondition(format!(
            "cursor boundary doc {}'s score moved; the corpus changed under the cursor — restart from the first page",
            cursor.doc_id
        )));
    }
    Ok((i + 1, false))
}

/// A page cut out of a fetched list.
#[derive(Debug)]
pub(super) struct Cut {
    pub(super) hits: Vec<QueryHit>,
    /// The next page's cursor; empty at the end of the list.
    pub(super) next: String,
    /// The boundary's rank in this fetch: how many rows of the fetched list
    /// stand before the page, and the boundary's own row where the fetch
    /// missed it. Zero without a cursor.
    pub(super) boundary: u32,
}

impl Cut {
    /// How many more rows this fetch holds before the boundary than the
    /// fetch that minted `cursor` did: rows a deeper search found late. No
    /// page holds them.
    pub(super) fn found_before(&self, cursor: Option<&Cursor>) -> u32 {
        cursor.map_or(0, |c| self.boundary.saturating_sub(c.rank))
    }

    /// The depth whose fetch holds this page whole, when the page is short
    /// of `k` only because rows stand before the boundary: the fetch of
    /// `fetched` rows came back full (`more_may_follow`), so it proves no
    /// end, and the page reaches past it.
    pub(super) fn depth_of_whole_page(
        &self,
        k: u32,
        fetched: u32,
        more_may_follow: bool,
    ) -> Option<u32> {
        let short = (self.hits.len() as u64) < u64::from(k);
        let depth = self.boundary.checked_add(k)?;
        (short && more_may_follow && depth > fetched).then_some(depth)
    }
}

/// Cut the k-page after the cursor out of the full fetched list, with
/// absolute ranks, and mint the next cursor. A full page has one. A page
/// that came up short has one only when `more_may_follow`: the search
/// returned as many rows as it was asked for, so it proves no end, and
/// the page is short because rows came to stand before the boundary. A
/// page left empty that way moves its boundary's rank to where it stands
/// now, so that the next page searches deeper. Otherwise nothing follows
/// at the served depth, and the list ends. `boundary` says what a cursor
/// whose row the list lacks means. A row the fetch missed keeps its
/// rank: an earlier page gave it, so the rows after it stand one lower
/// than the list has them.
pub(super) fn page(
    mut hits: Vec<QueryHit>,
    k: u32,
    cursor: Option<&Cursor>,
    boundary: Boundary,
    more_may_follow: bool,
) -> Result<Cut, Status> {
    let (start, missed) = match cursor {
        None => (0, false),
        Some(c) => resume_index(&hits, c, boundary)?,
    };
    let rank_of_boundary = start as u32 + u32::from(missed);
    for (i, hit) in hits.iter_mut().enumerate() {
        hit.rank = (i + 1) as u32 + u32::from(missed && i >= start);
    }
    let end = hits.len().min(start + k as usize);
    let page: Vec<QueryHit> = hits.drain(..end).skip(start).collect();
    let after = |rank: u32, score: f32, doc_id: u64| {
        Cursor {
            rank,
            score_bits: score.to_bits(),
            keys: None,
            doc_id,
        }
        .encode()
    };
    let next = match (page.last(), cursor) {
        (Some(last), _) if page.len() == k as usize || more_may_follow => {
            after(last.rank, last.score, last.doc_id)
        }
        (None, Some(c)) if more_may_follow && k > 0 => after(
            rank_of_boundary.max(1),
            f32::from_bits(c.score_bits),
            c.doc_id,
        ),
        _ => String::new(),
    };
    Ok(Cut {
        hits: page,
        next,
        boundary: rank_of_boundary,
    })
}

#[cfg(test)]
#[path = "cursor_tests.rs"]
mod tests;
