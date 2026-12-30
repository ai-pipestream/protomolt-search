//! A replica that answers before its slow primary can lack the newest rows. Each
//! answer to which it gave a part says so, on every route, and changes in nothing
//! else. An answer of the primaries alone says nothing.

use super::replica_failover::{ask_of, dense_page, health, ROUTES};
use super::*;
use common::in_process_node::after;
use pipestream_search::coordinator::FanoutLimits;
use pipestream_search::pb::{
    AggregateResponse, BooleanQuery, HealthStatus, QueryIssue, QueryIssueReason, QueryRequest,
    QueryStage, QueryStatus, SelectionQuery,
};
use std::time::Duration;

const HEDGE_MS: u32 = 30;

fn hedged(fleet: &FaultyFleet) -> CoordinatorServiceImpl {
    fleet.replicated().with_limits(FanoutLimits {
        hedge_delay: Some(Duration::from_millis(HEDGE_MS.into())),
        ..Default::default()
    })
}

/// The one issue of an answer in which the replica of shard 1 took part.
fn by_the_replica(issues: &[QueryIssue], fleet: &FaultyFleet, stage: QueryStage, case: &str) {
    let [issue] = issues else {
        panic!("{case}: {issues:?}");
    };
    let told = (issue.reason(), issue.stage(), issue.shard, &issue.target);
    let answered = QueryIssueReason::ReplicaAnswered;
    assert_eq!(told, (answered, stage, Some(1), &fleet.primary), "{case}");
    assert!(!issue.detail.is_empty(), "{case}");
}

#[tokio::test(start_paused = true)]
async fn an_answer_names_the_replica_that_was_faster_than_its_primary() {
    let fleet = FaultyFleet::start().await;
    let coordinator = hedged(&fleet);
    for (route, rpc, stage) in ROUTES {
        let well = after(0, ask_of(&coordinator, &fleet, route)).await.unwrap();
        assert_eq!(well.0, QueryStatus::Success as i32, "{route}");
        assert_eq!(well.3, [], "{route}: the primaries answered");
        fleet.faults.slow_start(rpc, Duration::from_millis(60));
        let asked = ask_of(&coordinator, &fleet, route);
        let (status, rows, covered, issues) = after(HEDGE_MS, asked).await.unwrap();
        fleet.faults.heal();
        assert_eq!(status, QueryStatus::Warn as i32, "{route}");
        assert_eq!(rows, well.1, "{route}: the same rows");
        assert_eq!(covered, well.2, "{route}: no shard is missing");
        by_the_replica(&issues, &fleet, stage, route);
        // A slow answer says nothing about the primary's health.
        let (_, targets) = health(&coordinator).await;
        let unhealthy = |it: &(bool, HealthStatus, QueryIssueReason)| {
            it.2 != QueryIssueReason::Unspecified || !it.0
        };
        assert!(!targets.iter().any(unhealthy), "{route}: {targets:?}");
    }
}

/// A `Query` reads each shard from the copy that answered its version read, by words
/// as by vectors. It is named once for all the stages, also to a request that refuses a
/// partial answer.
#[tokio::test(start_paused = true)]
async fn a_query_names_the_replica_once_and_can_be_continued() {
    let fleet = FaultyFleet::start().await;
    let coordinator = hedged(&fleet);
    let words = || lexical_leaf("words", "document");
    let vector = || dense_leaf("vector", &fleet.qvec);
    let both = SelectionQuery {
        node: Some(selection_query::Node::Boolean(BooleanQuery {
            should: vec![words(), vector()],
            ..Default::default()
        })),
    };
    for (kind, selection) in [("words", words()), ("vector", vector()), ("both", both)] {
        let request = QueryRequest {
            selection: Some(selection),
            allow_partial_results: Some(false),
            ..dense_page(&fleet.qvec, 3, "")
        };
        let well = query(&coordinator, request.clone()).await.unwrap();
        assert_eq!(well.issues, [], "{kind}");
        assert!(!well.next_cursor.is_empty(), "{kind}");
        let next = |cursor: &str| QueryRequest {
            cursor: cursor.to_string(),
            ..request.clone()
        };
        fleet
            .faults
            .slow_start("TermStats", Duration::from_millis(60));
        let first = query(&coordinator, request.clone()).await.unwrap();
        by_the_replica(&first.issues, &fleet, QueryStage::Admission, kind);
        assert_eq!(rows(&first), rows(&well), "{kind}");
        // The next page reads the same copy, and goes on from there.
        let second = query(&coordinator, next(&first.next_cursor)).await;
        let second = second.unwrap();
        by_the_replica(&second.issues, &fleet, QueryStage::Admission, kind);
        fleet.faults.heal();
        let continued = query(&coordinator, next(&well.next_cursor)).await.unwrap();
        assert_eq!(rows(&second), rows(&continued), "{kind}");
        assert_eq!(continued.issues, [], "{kind}");
    }
}

async fn count(coordinator: &CoordinatorServiceImpl) -> Result<AggregateResponse, tonic::Status> {
    let request = AggregateRequest {
        aggregations: vec![Aggregation {
            name: "years".into(),
            expression: "year".into(),
            op: AggregateOp::Sum as i32,
            ..Default::default()
        }],
        ..Default::default()
    };
    let answer = coordinator.aggregate(Request::new(request)).await?;
    Ok(answer.into_inner())
}

/// A count and a sum read each shard from the copy that answered its version read. They
/// go on without a primary that is gone, and fail when no copy of a shard is left.
#[tokio::test(start_paused = true)]
async fn an_aggregate_names_the_replica_that_counted_for_a_shard() {
    let fleet = FaultyFleet::start().await;
    let coordinator = hedged(&fleet);
    let well = after(0, count(&coordinator)).await.unwrap();
    assert_eq!(well.status(), QueryStatus::Success);
    assert_eq!((well.matched, well.issues.len()), (N_DOCS as u64, 0));
    let same = |answer: &AggregateResponse| {
        assert_eq!(answer.matched, well.matched);
        assert_eq!(answer.results, well.results);
        assert_eq!(answer.status(), QueryStatus::Warn);
    };

    let late = Duration::from_millis(60);
    fleet.faults.slow_start("TermStats", late);
    let hurried = after(HEDGE_MS, count(&coordinator)).await.unwrap();
    same(&hurried);
    by_the_replica(&hurried.issues, &fleet, QueryStage::Admission, "slow");
    // Without the hedge the primary counts, however late. Its version is read once: the
    // count names the rows of that version, so a write meanwhile is not in it.
    let patient = after(60, count(&fleet.replicated())).await.unwrap();
    assert_eq!(patient, well);
    fleet.faults.heal();

    fleet.faults.take_down(tonic::Code::Unavailable);
    let gone = count(&fleet.replicated()).await.unwrap();
    same(&gone);
    let [issue] = gone.issues.as_slice() else {
        panic!("{:?}", gone.issues);
    };
    let told = (issue.reason(), issue.shard, &issue.target);
    let failover = QueryIssueReason::ReplicaFailover;
    assert_eq!(told, (failover, Some(1), &fleet.primary));

    // The fleet accepts partial answers, and a count is still none.
    fleet.steady_calls.take_down(tonic::Code::Unavailable);
    let error = count(&fleet.replicated()).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
}
