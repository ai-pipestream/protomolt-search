//! A page that rows before its cursor left short is searched again, deeper.
//! The short page is a proper answer, and it is what the client gets when
//! that search gives none, is not allowed, or has no time. And lists of
//! groups, and a walk that does not find the cursor's own row again.

use super::fixtures::{dense_request, query, start_grouped_fixture, GROUPS};
use super::pages::{fleet, rows_before_cursor, PAGE};
use super::widen_together::far_query;
use super::*;
use pipestream_search::coordinator::{CoordinatorServiceImpl, FanoutLimits};
use pipestream_search::pb::{CollapseSpec, DenseExecutionMode, QueryResponse};
use std::time::{Duration, Instant};
use tonic::Code;

/// The list whose second page a row found late leaves short on the fleet of
/// `pages.rs`: its search holds one row more before the cursor.
const SHORT: u64 = 2;

async fn page_of(
    coordinator: &CoordinatorServiceImpl,
    cursor: &str,
    strict: bool,
) -> Result<QueryResponse, tonic::Status> {
    let mut request = dense_request(&far_query(SHORT), PAGE, DenseExecutionMode::Balanced);
    request.cursor = cursor.to_string();
    request.allow_partial_results = Some(!strict);
    query(coordinator, request).await
}

/// The short page as it is served: one row fewer than asked, the count of
/// one with its warning, every shard behind it, and a cursor.
fn assert_in_hand(page: &QueryResponse, what: &str) {
    assert_eq!(page.hits.len(), PAGE as usize - 1, "{what}");
    assert_eq!(rows_before_cursor(page), 1, "{what}");
    assert!(!page.next_cursor.is_empty(), "{what}");
}

/// The search for more of a page fails on one shard, or one shard does not
/// answer it in its time. The page in hand is served, to a request that
/// takes no partial answer too: every shard stands behind it. Its cursor
/// goes on, and the same page asked again once the shard is well is whole.
/// The request has a minute, so that on a busy host too it is the shard
/// and not the time that ends the second search.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_page_in_hand_is_served_when_the_search_for_more_gives_no_answer() {
    let (fleet, coordinator) = fleet("pages_in_hand", 3).await;
    let limits = FanoutLimits {
        shard_timeout: Duration::from_secs(5),
        query_timeout: Duration::from_secs(60),
        ..Default::default()
    };
    let coordinator = coordinator.with_limits(limits);
    // One shard has every fault, and the calls are counted there. A search ends
    // with its fault, and the calls it made to other shards can arrive later,
    // in the middle of the next search, or not at all.
    let faulty = &fleet[1].faults;
    let calls = || faulty.calls("StreamSearch");
    for strict in [false, true] {
        let first = page_of(&coordinator, "", strict).await.unwrap();
        assert_eq!(rows_before_cursor(&first), 0);
        let before = calls();
        faulty.refuse_after("StreamSearch", 1, Code::Unavailable);
        let lost = page_of(&coordinator, &first.next_cursor, strict)
            .await
            .unwrap();
        faulty.heal();
        assert_in_hand(&lost, "a shard refused the search for more");
        assert_eq!(calls() - before, 2, "the page was searched again");

        let before = calls();
        let stall = tokio::time::sleep(Duration::from_secs(12));
        faulty.change_after("StreamSearch", 1, stall);
        let began = Instant::now();
        let late = page_of(&coordinator, &first.next_cursor, strict)
            .await
            .unwrap();
        let waited = began.elapsed();
        assert_in_hand(&late, "a shard did not answer the search for more");
        assert_eq!(calls() - before, 2, "the page was searched again");
        assert!(waited < Duration::from_secs(11), "{waited:?}");
        assert_eq!(late.hits, lost.hits);
        while !faulty.changed() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let whole = page_of(&coordinator, &first.next_cursor, strict)
            .await
            .unwrap();
        assert_eq!(whole.hits.len(), PAGE as usize);
        assert_eq!(rows_before_cursor(&whole), 1);
        assert_eq!(whole.hits[..PAGE as usize - 1], lost.hits[..]);
        let next = page_of(&coordinator, &lost.next_cursor, strict)
            .await
            .unwrap();
        assert_eq!(next.hits.len(), PAGE as usize);
        assert_eq!(next.hits[0], whole.hits[PAGE as usize - 1]);
    }
}

/// A search that took more than a third of the request's time is not run
/// again: less than twice its time is left, the second could end the
/// request, and the page would be lost. The page is served short at once,
/// and the shards are searched once. Each shard starts two seconds late
/// and the request has six, so less than twice the run is left however
/// long the run takes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_is_not_searched_again_without_the_time_for_it() {
    let (fleet, coordinator) = fleet("pages_no_time", 3).await;
    let first = page_of(&coordinator, "", true).await.unwrap();
    let limits = FanoutLimits {
        query_timeout: Duration::from_secs(6),
        ..Default::default()
    };
    let hurried = coordinator.clone().with_limits(limits);
    for it in &fleet {
        it.faults.slow_start("StreamSearch", Duration::from_secs(2));
    }
    let before = fleet[0].faults.calls("StreamSearch");
    let short = page_of(&hurried, &first.next_cursor, true).await.unwrap();
    assert_in_hand(&short, "no time for a second search");
    assert_eq!(fleet[0].faults.calls("StreamSearch") - before, 1);
    for it in &fleet {
        it.faults.heal();
    }
    let whole = page_of(&coordinator, &first.next_cursor, true)
        .await
        .unwrap();
    assert_eq!(whole.hits.len(), PAGE as usize);
}

/// A page whose deeper search `max_k` does not allow is served short and is
/// searched once. Rows found late use up depth: the page after it would
/// reach past `max_k` and is refused with that name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_is_not_searched_past_max_k() {
    let (fleet, coordinator) = fleet("pages_max_k", 3).await;
    let coordinator = coordinator.with_max_k(2 * PAGE);
    let first = page_of(&coordinator, "", false).await.unwrap();
    let before = fleet[0].faults.calls("StreamSearch");
    let short = page_of(&coordinator, &first.next_cursor, false)
        .await
        .unwrap();
    assert_in_hand(&short, "max_k allows no deeper search");
    assert_eq!(fleet[0].faults.calls("StreamSearch") - before, 1);
    let refused = page_of(&coordinator, &short.next_cursor, false)
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused}");
    assert!(refused.message().contains("max_k"), "{refused}");
}

fn over(addrs: &[String]) -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::new(addrs.to_vec())
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL)
        .with_stream_search(true)
}

/// A list of groups does not end while groups follow, though a group found
/// late leaves a page short: with [`GROUPS`] groups, ten pages of twenty
/// all have a cursor, and no group comes twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_list_of_groups_does_not_end_while_groups_follow() {
    let (_fixture, addrs) = start_grouped_fixture().await;
    let coordinator = over(&addrs);
    let mut short = 0;
    for q in 0..6 {
        let vector = unit_vectors(1, DIM, 0x6209 + q);
        let mut cursor = String::new();
        let mut seen = std::collections::BTreeSet::new();
        for page in 0..10 {
            let mut request = dense_request(&vector, PAGE, DenseExecutionMode::Balanced);
            request.collapse = Some(CollapseSpec {
                column: "grp".into(),
                inner_hits: 0,
                map_key: None,
            });
            request.cursor = cursor;
            let got = query(&coordinator, request).await.unwrap();
            assert!(!got.next_cursor.is_empty(), "list {q} ends at page {page}");
            for group in &got.groups {
                assert!(
                    seen.insert(format!("{:?}", group.key)),
                    "list {q}: a group twice"
                );
            }
            if got.hits.len() < PAGE as usize {
                assert!(got.rows_before_cursor > 0, "list {q} page {page}");
                short += 1;
            }
            cursor = got.next_cursor;
        }
        assert!(seen.len() < GROUPS);
    }
    assert!(short > 0, "no page was short: the case was never met");
}

/// A deeper walk can fail to find the row its cursor names, on an idle
/// fleet: these lists did, on this graph of few links, and were refused
/// with "the corpus changed". The page starts at the place that row has in
/// the order instead: each list goes on, no row comes twice and the scores
/// never rise.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_list_goes_on_past_a_cursor_row_its_walk_missed() {
    let (_fixture, addrs) = start_grouped_fixture().await;
    let coordinator = over(&addrs);
    for (q, k) in [(43u64, 20u32), (76, 20), (157, 5), (196, 5), (158, 60)] {
        let vector = unit_vectors(1, DIM, 0x3A3A + q);
        let mut cursor = String::new();
        let mut seen = std::collections::BTreeSet::new();
        let mut last = f32::INFINITY;
        for page in 0..3 {
            let mut request = dense_request(&vector, k, DenseExecutionMode::Balanced);
            request.cursor = cursor;
            let got = query(&coordinator, request).await;
            let got = got.unwrap_or_else(|refused| panic!("list {q} page {page}: {refused}"));
            assert!(!got.next_cursor.is_empty(), "list {q} page {page}");
            for hit in &got.hits {
                assert!(seen.insert(hit.doc_id), "list {q} page {page}: a row twice");
                assert!(hit.score <= last, "list {q} page {page}: out of order");
                last = hit.score;
            }
            cursor = got.next_cursor;
        }
    }
}
