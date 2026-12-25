//! "Last week" and "today" in the text of a query count from the moment the
//! coordinator got the query's first page, in UTC.

use super::filters_alone::{ids, lexical};
use super::*;
use pipestream_search::harness::{serve_node, start_relay_over};
use pipestream_search::pb::QueryResponse;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, UNIX_EPOCH};

/// Tuesday, December 31, 2024.
const DEC_31: u64 = 1_735_603_200;
/// Wednesday, January 1, 2025.
const JAN_1: u64 = DEC_31 + DAY;
const DAY: u64 = 86_400;
const HOUR: u64 = 3_600;

/// The second of each document's date. All have the same text.
const DATES: [u64; 7] = [
    DEC_31 - 8 * DAY + 12 * HOUR, // Monday of the week before
    DEC_31 - 2 * DAY,             // Sunday, the last day of that week
    DEC_31 - DAY + 12 * HOUR,     // Monday
    DEC_31,
    JAN_1 - HOUR / 2,
    JAN_1,
    JAN_1 + 12 * HOUR,
];
const TEXT: &str = "recalls of now and March";

/// A clock that stands where the test puts it.
#[derive(Clone)]
struct Clock(Arc<AtomicU64>);

impl Clock {
    fn at(seconds: u64) -> Self {
        Self(Arc::new(AtomicU64::new(seconds)))
    }

    fn set(&self, seconds: u64) {
        self.0.store(seconds, Ordering::SeqCst);
    }

    /// `coordinator` with this clock.
    fn of(&self, coordinator: CoordinatorServiceImpl) -> CoordinatorServiceImpl {
        let seconds = Arc::clone(&self.0);
        let now = move || UNIX_EPOCH + Duration::from_secs(seconds.load(Ordering::SeqCst));
        coordinator.with_query_clock(now)
    }

    /// `coordinator` reading filters from the text of a query by this clock.
    fn read_by(&self, coordinator: CoordinatorServiceImpl) -> CoordinatorServiceImpl {
        reading_filters(self.of(coordinator))
    }
}

/// A shard over [`DATES`].
async fn dated_node() -> NodeServiceImpl {
    let node = NodeServiceImpl::new(None, nlp_node_config(0));
    let docs = DATES.map(|seconds| AddDocumentsRequest {
        text: TEXT.into(),
        analysis: Some(body_spec()),
        integers: vec![IntegerValue {
            field: "doc_date".into(),
            value: seconds as i64 * 1_000_000,
        }],
        ..Default::default()
    });
    NodeLink::local(Arc::new(node.clone()))
        .add_documents(tokio_stream::iter(docs))
        .await
        .unwrap();
    node
}

async fn answer(coordinator: &CoordinatorServiceImpl, request: QueryRequest) -> QueryResponse {
    SearchService::query(coordinator, Request::new(request))
        .await
        .unwrap()
        .into_inner()
}

async fn found(coordinator: &CoordinatorServiceImpl, text: &str) -> Vec<u64> {
    ids(&answer(coordinator, lexical(text, 100)).await)
}

/// Around the end of a day, a month and a year.
#[tokio::test]
async fn a_relative_date_counts_from_the_moment_of_the_query() {
    let clock = Clock::at(JAN_1 - 1);
    let node = Arc::new(dated_node().await);
    let coordinator = clock.read_by(CoordinatorServiceImpl::with_local_nodes(vec![node]));
    let expected: [(&str, &[u64], &[u64]); 15] = [
        ("recalls today", &[3, 4], &[5, 6]),
        ("recalls yesterday", &[2], &[3, 4]),
        ("recalls since yesterday", &[2, 3, 4, 5, 6], &[3, 4, 5, 6]),
        ("recalls last week", &[0, 1], &[0, 1]),
        ("recalls this week", &[2, 3, 4, 5, 6], &[2, 3, 4, 5, 6]),
        ("recalls this month", &[0, 1, 2, 3, 4], &[5, 6]),
        ("recalls last month", &[], &[0, 1, 2, 3, 4]),
        ("recalls this year", &[0, 1, 2, 3, 4], &[5, 6]),
        ("recalls last year", &[], &[0, 1, 2, 3, 4]),
        // Up to the start of today.
        ("recalls in the last 7 days", &[1, 2], &[1, 2, 3, 4]),
        ("recalls in the last hour", &[4], &[4]),
        ("recalls in the last 24 hours", &[3, 4], &[3, 4]),
        (
            "recalls from 2024-12-29 to today",
            &[1, 2, 3, 4],
            &[1, 2, 3, 4, 5, 6],
        ),
        ("recalls from 2024-12-20 to last Monday", &[0], &[0]),
        ("today", &[3, 4], &[5, 6]),
    ];
    for (text, in_2024, in_2025) in expected {
        for (moment, expected) in [(JAN_1 - 1, in_2024), (JAN_1, in_2025)] {
            clock.set(moment);
            assert_eq!(found(&coordinator, text).await, expected, "{text}");
        }
    }
}

/// "In March" may be the last one or the next, and "now" is one second.
#[tokio::test]
async fn a_phrase_that_does_not_say_when_stays_words() {
    let clock = Clock::at(JAN_1);
    let node = Arc::new(dated_node().await);
    let coordinator = clock.read_by(CoordinatorServiceImpl::with_local_nodes(vec![node]));
    for text in [
        "recalls now",
        "recalls in March",
        "recalls on Monday",
        "recalls in Q3",
        "recalls on January 1",
        "now",
        "March",
    ] {
        let answer = answer(&coordinator, lexical(text, 100)).await;
        assert_eq!(ids(&answer), [0, 1, 2, 3, 4, 5, 6], "{text}");
        assert_eq!(answer.executed, "bm25_search", "{text}");
    }
    // "Now" and "March" are searched for: without "recalls" they still match.
    let (alone, both) = (
        answer(&coordinator, lexical("recalls", 1)).await,
        answer(&coordinator, lexical("recalls in March", 1)).await,
    );
    assert!(both.hits[0].score > alone.hits[0].score);
}

/// Every page has the filters of the first, however late it is fetched.
#[tokio::test]
async fn pages_after_midnight_keep_the_dates_of_the_first() {
    let clock = Clock::at(JAN_1);
    let node = Arc::new(dated_node().await);
    let coordinator = clock.read_by(CoordinatorServiceImpl::with_local_nodes(vec![node]));
    let sort = vec![pipestream_search::pb::QuerySort {
        column: "doc_date".into(),
        ..Default::default()
    }];
    for (text, sort, expected) in [
        ("recalls today", vec![], vec![3, 4]),
        ("today", vec![], vec![3, 4]),
        ("recalls today", sort, vec![3, 4]),
        ("recalls since yesterday", vec![], vec![2, 3, 4, 5, 6]),
        ("recalls in the last 36 hours", vec![], vec![2, 3, 4]),
    ] {
        let mut request = QueryRequest {
            sort,
            ..lexical(text, 1)
        };
        let mut seen = Vec::new();
        // The first page a second before midnight, each other a day later
        // than the one before it.
        for days in 0.. {
            clock.set(JAN_1 - 1 + days * DAY);
            let page = answer(&coordinator, request.clone()).await;
            seen.extend(ids(&page));
            if page.next_cursor.is_empty() {
                break;
            }
            request.cursor = page.next_cursor;
        }
        assert_eq!(seen, expected, "{text}");
    }
}

/// Where nothing reads the text, no answer depends on the time: the same query
/// has the same cursor whenever it runs. Where the text is read, the cursor has
/// the time of the first page, and the next page uses it.
#[tokio::test]
async fn a_cursor_has_the_time_only_where_the_text_is_read() {
    let clock = Clock::at(JAN_1 - 1);
    let nodes = vec![Arc::new(dated_node().await)];
    let local = || CoordinatorServiceImpl::with_local_nodes(nodes.clone());
    let words = Some(TURBO_ANALYSIS_BACKEND.to_string());
    let plain = clock.of(local().with_bm25(words, Default::default()));
    let reading = clock.read_by(local());
    for (coordinator, reads) in [(plain, false), (reading, true)] {
        clock.set(JAN_1 - 1);
        let request = lexical("recalls today", 1);
        let first = answer(&coordinator, request.clone()).await;
        clock.set(JAN_1);
        let later = answer(&coordinator, request.clone()).await;
        assert_ne!(first.next_cursor, "", "the text read: {reads}");
        let same = later.next_cursor == first.next_cursor;
        assert_eq!(same, !reads, "the text read: {reads}");
        let next = QueryRequest {
            cursor: first.next_cursor.clone(),
            ..request
        };
        let second = answer(&coordinator, next).await;
        // Document 3 is the first of December 31, document 5 of January 1.
        let expected = if reads { [3, 4, 5] } else { [0, 1, 0] };
        assert_eq!(
            [ids(&first), ids(&second), ids(&later)].concat(),
            expected,
            "the text read: {reads}"
        );
    }
}

/// The root reads the dates. A relay below it takes them as they are, even
/// when it reads filters too and its clock is a year behind.
#[tokio::test]
async fn a_relay_does_not_read_dates_by_its_own_clock() {
    let (shard, _) = serve_node(dated_node().await).await;
    let behind = Clock::at(JAN_1 - 365 * DAY);
    let below = behind.read_by(CoordinatorServiceImpl::new(vec![shard]));
    let (relay, _, _) = start_relay_over(below).await;
    let root = Clock::at(JAN_1).read_by(CoordinatorServiceImpl::new(vec![relay]));
    assert_eq!(found(&root, "recalls today").await, [5, 6]);
    assert_eq!(found(&root, "yesterday").await, [3, 4]);
}
