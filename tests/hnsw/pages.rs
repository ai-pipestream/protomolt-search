//! Lists of pages over a streamed graph search on a healthy, idle fleet. A
//! later page searches deeper than the one before it, and a deeper walk can
//! find a row that ranks before the cursor and that the earlier page missed.

use super::fixtures::{dense_request, query};
use super::seeded_cap::identified_coordinator;
use super::widen_together::{far_query, on_side, shard, Shard, GONE, ROWS};
use super::*;
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::pb::{
    DenseExecutionMode, QueryIssueReason, QueryResponse, QueryStage, QueryStatus,
};
use std::collections::BTreeSet;

pub(super) const PAGE: u32 = 20;

pub(super) async fn fleet(tag: &str, shards: usize) -> (Vec<Shard>, CoordinatorServiceImpl) {
    let mut fleet = Vec::new();
    for at in 0..shards {
        fleet.push(shard(tag, at, None).await);
    }
    let addrs: Vec<String> = fleet.iter().map(|it| it.addr.clone()).collect();
    (
        fleet,
        identified_coordinator(addrs).with_stream_search(true),
    )
}

/// Every row the shards hold, with its true score for query `q`.
fn truth(q: u64, shards: usize) -> Vec<(u64, f32)> {
    let vector = far_query(q);
    let mut all = Vec::new();
    for at in 0..shards {
        let rows = on_side(ROWS, 1.0, 0x71DE_0000 + at as u64);
        for (i, row) in rows.as_chunks::<DIM>().0.iter().enumerate().skip(GONE) {
            let score: f32 = row.iter().zip(&vector).map(|(a, b)| a * b).sum();
            all.push(((at * 2 * ROWS + i) as u64, score));
        }
    }
    all
}

/// The page says whether its search found rows before its cursor: the count
/// and the one warning go together, and the warning names no shard.
pub(super) fn rows_before_cursor(page: &QueryResponse) -> u32 {
    let reasons: Vec<_> = page.issues.iter().map(|it| it.reason()).collect();
    if page.rows_before_cursor == 0 {
        assert_eq!(page.status(), QueryStatus::Success, "{:?}", page.issues);
        assert_eq!(reasons, []);
    } else {
        assert_eq!(page.status(), QueryStatus::Warn);
        assert_eq!(reasons, [QueryIssueReason::RowsBeforeCursor]);
        let issue = &page.issues[0];
        assert_eq!((issue.shard, issue.stage()), (None, QueryStage::Dense));
        let said = format!("holds {} more row(s)", page.rows_before_cursor);
        assert!(issue.detail.contains(&said), "{issue:?}");
    }
    let coverage = page.coverage.unwrap();
    assert_eq!(coverage.shards_complete, coverage.shards_planned);
    page.rows_before_cursor
}

/// Nine thousand rows hold far more than four pages. Each page is full and
/// has a cursor, no row comes twice, and the scores never rise, also for a
/// request that takes no partial answer. Where a deeper search found rows
/// before the cursor, the page says how many, and that many better rows
/// that no page gave do exist.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_list_of_pages_does_not_end_while_rows_follow() {
    let (_fleet, coordinator) = fleet("pages", 3).await;
    let mut found_late = Vec::new();
    for q in 0..15 {
        let truth = truth(q, 3);
        let mut seen = BTreeSet::new();
        let mut cursor = String::new();
        let mut last = f32::INFINITY;
        for page in 0..4 {
            let mut request = dense_request(&far_query(q), PAGE, DenseExecutionMode::Balanced);
            request.cursor = cursor.clone();
            request.allow_partial_results = (q % 2 == 0).then_some(false);
            let got = query(&coordinator, request).await.unwrap();
            let before = rows_before_cursor(&got);
            if before > 0 {
                let better = |(id, score): &&(u64, f32)| *score > last + 1e-6 && !seen.contains(id);
                let better = truth.iter().filter(better).count();
                assert!(
                    better >= before as usize,
                    "query {q} page {page}: {better} of {before}"
                );
                found_late.push((q, page, before));
            }
            assert_eq!(got.hits.len(), PAGE as usize, "query {q} page {page}");
            assert!(!got.next_cursor.is_empty(), "query {q} page {page}");
            for hit in &got.hits {
                assert!(
                    seen.insert(hit.doc_id),
                    "query {q} page {page}: a row twice"
                );
                assert!(hit.score <= last, "query {q} page {page}: out of order");
                last = hit.score;
            }
            cursor = got.next_cursor;
        }
    }
    println!("PAGES found late (query, page, rows): {found_late:?}");
    // The case is met: without it this test would prove nothing.
    assert!(!found_late.is_empty());
}

/// A list ends: paged to its end, a shard gives each row once at most, and
/// the last page is the one whose search came back short.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_list_of_pages_ends_when_the_search_runs_out() {
    let (_fleet, coordinator) = fleet("pages_end", 1).await;
    let k = 500;
    let mut seen = BTreeSet::new();
    let mut cursor = String::new();
    let mut pages = Vec::new();
    loop {
        let mut request = dense_request(&far_query(3), k, DenseExecutionMode::Balanced);
        request.cursor = cursor.clone();
        let got = query(&coordinator, request).await.unwrap();
        let before = rows_before_cursor(&got);
        for hit in &got.hits {
            assert!(seen.insert(hit.doc_id), "a row twice");
        }
        pages.push((got.hits.len(), before));
        cursor = got.next_cursor;
        if cursor.is_empty() {
            break;
        }
        assert_eq!(got.hits.len(), k as usize, "{pages:?}");
        assert!(pages.len() < 12, "{pages:?}");
    }
    println!(
        "PAGES to the end (rows, found late): {pages:?}, {} rows in all",
        seen.len()
    );
    let last = pages.last().unwrap().0;
    assert!(last < k as usize, "{pages:?}");
    assert!(
        seen.len() <= ROWS - GONE && seen.len() > (ROWS - GONE) * 9 / 10,
        "{}",
        seen.len()
    );
}
