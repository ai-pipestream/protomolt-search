//! A query searches at the versions its shards told last while it asks for them again,
//! and its answer is of the versions they tell now.

use super::round_trips::delete_a_row;
use super::*;
use pipestream_search::pb::{filter_query, QueryIssueReason, QueryStatus};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tonic::{Code, Status};

const VERSIONS: &str = "TermStats";
const DENSE_SCAN: &str = "StreamSearch";
const TEXT_SCAN: &str = "Bm25QueryStream";
/// Every call that reads rows for one of [`shapes`].
const SCANS: [&str; 5] = [
    DENSE_SCAN,
    TEXT_SCAN,
    "Bm25Rescore",
    "SearchShard",
    "FetchValues",
];

/// A query of each shape that reads shard 1, and the call that begins it.
fn shapes(fleet: &FaultyFleet) -> [(&'static str, QueryRequest); 3] {
    let asking = |selection| QueryRequest {
        request_id: "ahead".into(),
        k: 2 * SHARD_DOCS as u32,
        selection: Some(selection),
        shard_timeout_ms: Some(SHARD_TIMEOUT_MS),
        ..Default::default()
    };
    let rrf = selection_score_strategy::Strategy::Rrf(RrfScore::default());
    let both = vec![dense_leaf("vec", &fleet.qvec), lexical_leaf("lex", "zebra")];
    [
        ("dense", asking(dense_leaf("vec", &fleet.qvec))),
        ("text", asking(lexical_leaf("lex", "zebra"))),
        (
            "both",
            asking(composite(SelectionOperator::Or, both, Some(rrf))),
        ),
    ]
}

/// `answer` encoded without its cursor, which each coordinator signs with a key of its own.
fn told(mut answer: QueryResponse) -> Vec<u8> {
    answer.next_cursor.clear();
    encoded_answer(&answer)
}

fn scans(faults: &Faults) -> usize {
    SCANS.iter().map(|rpc| faults.calls(rpc)).sum()
}

/// A coordinator that heard twice from every shard that `request` asks, and its
/// second answer.
async fn warmed(
    coordinator: CoordinatorServiceImpl,
    request: &QueryRequest,
) -> (CoordinatorServiceImpl, QueryResponse) {
    query(&coordinator, request.clone()).await.unwrap();
    let answer = query(&coordinator, request.clone()).await.unwrap();
    (coordinator, answer)
}

/// Wait while shard 1 holds the call for its version, and tell how many calls for
/// rows shard 0 got meanwhile.
async fn scans_before_the_version(
    fleet: &FaultyFleet,
    coordinator: &CoordinatorServiceImpl,
    request: &QueryRequest,
) -> (usize, QueryResponse) {
    fleet.faults.hold(VERSIONS);
    let before = scans(&fleet.shard_0_calls);
    let answer = query(coordinator, request.clone());
    tokio::pin!(answer);
    let wait = Duration::from_millis(u64::from(SHARD_TIMEOUT_MS) / 2);
    let early = tokio::time::timeout(wait, &mut answer).await;
    assert!(early.is_err(), "an answer without the version of a shard");
    let ahead = scans(&fleet.shard_0_calls) - before;
    fleet.faults.heal();
    let answer = answer.await.unwrap();
    (ahead, answer)
}

#[tokio::test(start_paused = true)]
async fn a_query_searches_before_the_versions_are_told_once_they_held_still() {
    let fleet = FaultyFleet::start().await;
    for (name, request) in shapes(&fleet) {
        let coordinator = fleet.coordinator();
        for look in ["first", "second"] {
            let (ahead, _) = scans_before_the_version(&fleet, &coordinator, &request).await;
            assert_eq!(ahead, 0, "{name}, {look} look");
        }
        let before = scans(&fleet.shard_0_calls);
        let usual = query(&fleet.coordinator(), request.clone()).await.unwrap();
        let whole = scans(&fleet.shard_0_calls) - before;
        let (ahead, answer) = scans_before_the_version(&fleet, &coordinator, &request).await;
        assert_eq!(ahead, whole, "{name}: all of it ran, and only once");
        assert_eq!(told(answer), told(usual), "{name}");
    }
}

/// A search ahead that counts costs nothing, so there is always one more.
#[tokio::test(start_paused = true)]
async fn queries_search_ahead_for_as_long_as_nothing_is_written() {
    let fleet = FaultyFleet::start().await;
    let [_, (_, request), _] = shapes(&fleet);
    let (coordinator, _) = warmed(fleet.coordinator(), &request).await;
    for _ in 0..20 {
        query(&coordinator, request.clone()).await.unwrap();
    }
    let (ahead, _) = scans_before_the_version(&fleet, &coordinator, &request).await;
    assert!(ahead > 0, "the searches before it are paid back");
}

/// A relay names no rows, so nothing can be read at the version it told.
#[tokio::test(start_paused = true)]
async fn beside_a_relay_a_query_waits_for_the_versions() {
    let fleet = FaultyFleet::start().await;
    for (name, request) in shapes(&fleet) {
        let (coordinator, usual) = warmed(fleet.beside_a_relay(), &request).await;
        let (ahead, answer) = scans_before_the_version(&fleet, &coordinator, &request).await;
        assert_eq!(ahead, 0, "{name}");
        assert_eq!(rows(&answer), rows(&usual), "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_change_before_the_query_is_in_its_answer() {
    let fleet = FaultyFleet::start().await;
    for (name, request) in shapes(&fleet) {
        let (coordinator, before) = warmed(fleet.coordinator(), &request).await;
        let mut hits = before.hits.iter().map(|hit| hit.doc_id);
        let row = hits.find(|row| *row >= SHARD_DOCS as u64).unwrap();
        delete_a_row(&fleet, row).await;
        let answer = query(&coordinator, request.clone()).await.unwrap();
        let usual = query(&fleet.coordinator(), request).await.unwrap();
        assert_ne!(rows(&answer), rows(&before), "{name}");
        assert_eq!(told(answer), told(usual), "{name}");
    }
}

/// Tells when it is dropped.
struct WhenDropped(Arc<AtomicBool>);

impl Drop for WhenDropped {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

#[tokio::test(start_paused = true)]
async fn the_scan_of_a_dropped_run_is_ended_on_its_shard() {
    let fleet = FaultyFleet::start().await;
    let [dense, text, _] = shapes(&fleet);
    for ((name, request), scan) in [(dense, DENSE_SCAN), (text, TEXT_SCAN)] {
        let (coordinator, _) = warmed(fleet.coordinator(), &request).await;
        // Shard 0 moves. Shard 1 does not, and its scan would never end.
        let gone = DeleteDocumentsRequest {
            doc_ids: vec![if name == "dense" { 2 } else { 3 }],
            ..Default::default()
        };
        fleet.node(0).delete_documents(gone).await.unwrap();
        let ended = Arc::new(AtomicBool::default());
        let dropped = WhenDropped(Arc::clone(&ended));
        let before = fleet.faults.calls(scan);
        fleet.faults.change_after(scan, 0, async move {
            let _dropped = dropped;
            std::future::pending::<()>().await
        });
        let answer = query(&coordinator, request.clone()).await.unwrap();
        assert!(ended.load(Ordering::Relaxed), "{name}");
        assert_eq!(fleet.faults.calls(scan), before + 2, "{name}");
        let usual = query(&fleet.coordinator(), request).await.unwrap();
        assert_eq!(answer.status(), QueryStatus::Success, "{name}");
        assert_eq!(told(answer), told(usual), "{name}");
    }
}

/// The replica here is the same node by another address, so its version is the one that
/// was told before. It is another copy all the same.
#[tokio::test(start_paused = true)]
async fn the_version_of_another_copy_is_not_the_one_told_before() {
    let fleet = FaultyFleet::start().await;
    for (name, request) in shapes(&fleet) {
        let (coordinator, usual) = warmed(fleet.replicated(), &request).await;
        fleet.faults.refuse(VERSIONS, Code::Unavailable);
        let before = scans(&fleet.steady_calls);
        let answer = query(&coordinator, request).await.unwrap();
        fleet.faults.heal();
        assert_eq!(rows(&answer), rows(&usual), "{name}");
        assert!(scans(&fleet.steady_calls) > before, "{name}");
        let told: Vec<_> = answer.issues.iter().map(|issue| issue.reason()).collect();
        assert_eq!(told, [QueryIssueReason::ReplicaFailover], "{name}");
    }
}

/// What a shard does wrong under a search that began early is told as under any other,
/// and costs no second search.
#[tokio::test(start_paused = true)]
async fn a_shard_lost_to_a_search_that_began_early_is_told_as_ever() {
    let fleet = FaultyFleet::start().await;
    for (name, request) in shapes(&fleet) {
        for partial in [true, false] {
            let request = QueryRequest {
                allow_partial_results: Some(partial),
                ..request.clone()
            };
            let ask = |coordinator: CoordinatorServiceImpl| {
                let (request, calls) = (request.clone(), &fleet.shard_0_calls);
                async move {
                    let before = scans(calls);
                    let answer = query(&coordinator, request).await;
                    let answer = answer.map(told);
                    let refused = |error: Status| (error.code(), error.message().to_string());
                    (answer.map_err(refused), scans(calls) - before)
                }
            };
            let (coordinator, _) = warmed(fleet.coordinator(), &request).await;
            for scan in SCANS {
                fleet.faults.refuse(scan, Code::Unavailable);
            }
            let usual = ask(fleet.coordinator()).await;
            let early = ask(coordinator).await;
            fleet.faults.heal();
            assert_eq!(usual.0.is_ok(), partial, "{name}");
            assert_eq!(early, usual, "{name}, partial {partial}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_stream_shows_rows_only_once_the_versions_stand() {
    let fleet = FaultyFleet::start().await;
    for (name, request) in shapes(&fleet) {
        let (coordinator, usual) = warmed(fleet.coordinator(), &request).await;
        fleet.faults.hold(VERSIONS);
        let before = scans(&fleet.shard_0_calls);
        let request = QueryStreamRequest {
            collection: String::new(),
            query: Some(request),
        };
        let stream = coordinator.query_stream(Request::new(request)).await;
        let mut stream = stream.unwrap().into_inner();
        let accepted = stream.next().await.unwrap().unwrap();
        let mut events = vec![accepted];
        let wait = Duration::from_millis(u64::from(SHARD_TIMEOUT_MS) / 2);
        let shown = tokio::time::timeout(wait, stream.next()).await;
        assert!(shown.is_err(), "{name}: {shown:?}");
        assert!(scans(&fleet.shard_0_calls) > before, "{name}: it searches");
        fleet.faults.heal();
        while let Some(event) = stream.next().await {
            events.push(event.unwrap());
        }
        let (revisions, completion) = stream_parts(&events);
        assert!(revisions.len() > 1, "{name}");
        let answer = completion.response.as_ref().unwrap();
        assert_eq!(rows(answer), rows(&usual), "{name}");
    }
}

/// `selection` and a filter by `cel`.
fn filtered(selection: SelectionQuery, cel: &str) -> SelectionQuery {
    let filter = FilterQuery {
        id: "filter".into(),
        predicate: Some(filter_query::Predicate::Cel(cel.into())),
    };
    let filter = SelectionQuery {
        node: Some(selection_query::Node::Filter(filter)),
    };
    composite(SelectionOperator::And, vec![selection, filter], None)
}

/// A search that is invalid whatever the shards hold is refused before one is asked for
/// rows, early or not. Only a column that no shard knows takes a search to find out, and
/// beside a relay a second one, which asks the children that the relay had skipped.
#[tokio::test(start_paused = true)]
async fn an_invalid_search_costs_no_more_when_it_begins_early() {
    let fleet = FaultyFleet::start().await;
    let dense = || dense_leaf("vec", &fleet.qvec);
    let [(_, warming), ..] = shapes(&fleet);
    for (relays, coordinator) in [(0, fleet.coordinator()), (1, fleet.beside_a_relay())] {
        let (coordinator, _) = warmed(coordinator, &warming).await;
        for (name, selection, searches) in [
            ("no expression", filtered(dense(), "year >"), 0),
            ("no number", dense_leaf("vec", &[f32::NAN; DIM]), 0),
            ("no words", lexical_leaf("lex", ""), 0),
            ("no column", filtered(dense(), "yeer > 3"), 1 + relays),
        ] {
            let request = QueryRequest {
                selection: Some(selection),
                ..warming.clone()
            };
            let before = [&fleet.shard_0_calls, &fleet.faults].map(scans);
            let refused = query(&coordinator, request).await.unwrap_err();
            assert_eq!(refused.code(), Code::InvalidArgument, "{name}: {refused}");
            let after = [&fleet.shard_0_calls, &fleet.faults].map(scans);
            assert_eq!(after, before.map(|calls| calls + searches), "{name}");
        }
    }
}
