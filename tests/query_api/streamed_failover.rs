//! A streamed plain search fails over to a shard's replica as the unary
//! fan-out does: when its primary fails before sending anything, when it
//! fails in the middle of its scan after some of its rows were merged and
//! had raised the floor, and when it is down for every call, the backend
//! read included. The answer is the whole one, with no row twice, under a
//! `REPLICA_FAILOVER` warning. A refusal leaves the replica unasked, and
//! two failed copies are weighed together.
use super::*;
use pipestream_search::pb::{QueryIssue, QueryIssueReason, QueryStage, QueryStatus, ScoredHit};
use tonic::Code;

/// What a streamed plain search says of itself: status, rows, coverage
/// and issues.
type Told = (
    i32,
    Vec<(u64, u32)>,
    Option<pipestream_search::pb::QueryCoverage>,
    Vec<QueryIssue>,
);

/// Shard 1 lost after some of its rows were merged: the answer keeps them.
fn kept_part_of_shard_1() -> Option<pipestream_search::pb::QueryCoverage> {
    Some(pipestream_search::pb::QueryCoverage {
        shards_partial: 1,
        shards_missing: 0,
        ..coverage(2, 1, 0).unwrap()
    })
}

async fn streamed(
    coordinator: &CoordinatorServiceImpl,
    fleet: &FaultyFleet,
) -> Result<Told, tonic::Status> {
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k: 8,
        vector: fleet.qvec.clone(),
        shard_timeout_ms: Some(300),
        ..Default::default()
    };
    let answer = coordinator
        .clone()
        .with_stream_search(true)
        .search(Request::new(request))
        .await?
        .into_inner();
    let score = |hit: &ScoredHit| (hit.vector_id, hit.score.to_bits());
    let rows = answer.hits.iter().map(score).collect();
    Ok((answer.status, rows, answer.coverage, answer.issues))
}

/// `told` is the whole answer `well` gave, under one failover warning
/// against shard 1's primary.
fn assert_failed_over(fleet: &FaultyFleet, case: &str, well: &Told, told: &Told) {
    let (status, rows, covered, issues) = told;
    assert_eq!(*status, QueryStatus::Warn as i32, "{case}");
    assert_eq!(rows, &well.1, "{case}: the same rows, none twice");
    assert_eq!(*covered, coverage(2, 2, 0), "{case}");
    let [issue] = issues.as_slice() else {
        panic!("{case}: {issues:?}");
    };
    let told = (issue.reason, issue.stage, issue.shard, &issue.target);
    let failover = QueryIssueReason::ReplicaFailover as i32;
    let expected = (failover, QueryStage::Dense as i32, Some(1), &fleet.primary);
    assert_eq!(told, expected, "{case}");
    assert!(!issue.detail.is_empty(), "{case}: the primary's error");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_answers_for_a_streamed_primary_that_fails_before_sending_anything() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated();
    let well = streamed(&coordinator, &fleet).await.unwrap();
    assert_eq!(well.0, QueryStatus::Success as i32);
    assert_eq!(well.1.len(), 8);
    // A reset stream, an unavailable node, and three errors of its own copy.
    let codes = [
        Code::Unavailable,
        Code::Aborted,
        Code::Internal,
        Code::DataLoss,
    ];
    for fault in std::iter::once(None).chain(codes.map(Some)) {
        match fault {
            None => fleet.faults.break_in_transit("StreamSearch"),
            Some(code) => fleet.faults.refuse("StreamSearch", code),
        }
        let asked = fleet.steady_calls.calls("StreamSearch");
        let told = streamed(&coordinator, &fleet).await.unwrap();
        fleet.faults.heal();
        let case = format!("{fault:?}");
        assert_eq!(
            fleet.steady_calls.calls("StreamSearch"),
            asked + 1,
            "{case}"
        );
        assert_failed_over(&fleet, &case, &well, &told);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_finishes_the_scan_of_a_primary_that_fails_after_its_rows_were_merged() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated();
    let well = streamed(&coordinator, &fleet).await.unwrap();
    assert_eq!(well.0, QueryStatus::Success as i32);
    for code in [Code::Unavailable, Code::Internal] {
        fleet.faults.fail_after_rows(code);
        let asked = fleet.steady_calls.calls("StreamSearch");
        let told = streamed(&coordinator, &fleet).await.unwrap();
        fleet.faults.heal();
        let case = format!("{code:?}");
        assert_eq!(
            fleet.steady_calls.calls("StreamSearch"),
            asked + 1,
            "{case}"
        );
        assert_failed_over(&fleet, &case, &well, &told);
    }
    // Without a replica, the same failure loses the shard under a warning
    // and keeps only the rows the primary sent before it failed.
    fleet.faults.fail_after_rows(Code::Unavailable);
    let (status, rows, covered, _) = streamed(&fleet.coordinator(), &fleet).await.unwrap();
    fleet.faults.heal();
    assert_eq!(status, QueryStatus::Warn as i32);
    assert_eq!(covered, kept_part_of_shard_1());
    assert!(rows.iter().all(|row| well.1.contains(row)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_answers_for_a_streamed_primary_that_is_down_for_every_call() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated();
    let well = streamed(&coordinator, &fleet).await.unwrap();
    // The backend read that opens the search fails over first, then the
    // scan itself: the whole answer, with one failover warning per stage.
    fleet.faults.take_down(Code::Unavailable);
    let (status, rows, covered, issues) = streamed(&coordinator, &fleet).await.unwrap();
    fleet.faults.heal();
    assert_eq!(status, QueryStatus::Warn as i32);
    assert_eq!(rows, well.1, "the same rows, none twice");
    assert_eq!(covered, coverage(2, 2, 0));
    let told: Vec<(i32, i32, Option<u32>)> = issues
        .iter()
        .map(|issue| (issue.reason, issue.stage, issue.shard))
        .collect();
    let failover = QueryIssueReason::ReplicaFailover as i32;
    let expected = vec![
        (failover, QueryStage::Admission as i32, Some(1)),
        (failover, QueryStage::Dense as i32, Some(1)),
    ];
    assert_eq!(told, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streamed_primary_that_refuses_the_request_leaves_its_replica_unasked() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated();
    for code in [
        Code::InvalidArgument,
        Code::PermissionDenied,
        Code::FailedPrecondition,
    ] {
        fleet.faults.refuse("StreamSearch", code);
        let refused = streamed(&coordinator, &fleet).await.unwrap_err();
        fleet.faults.heal();
        assert_eq!(refused.code(), code, "{refused}");
        assert_eq!(fleet.steady_calls.calls("StreamSearch"), 0, "{code:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_streamed_copies_failing_are_weighed_together() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated();
    let well = streamed(&coordinator, &fleet).await.unwrap();

    // Both away: the request, which accepts a partial answer, goes on
    // without the shard, keeping what the primary had sent.
    fleet.faults.fail_after_rows(Code::Unavailable);
    fleet.steady_calls.refuse("StreamSearch", Code::Unavailable);
    let (status, rows, covered, issues) = streamed(&coordinator, &fleet).await.unwrap();
    fleet.faults.heal();
    fleet.steady_calls.heal();
    assert_eq!(status, QueryStatus::Warn as i32);
    assert_eq!(covered, kept_part_of_shard_1());
    assert!(rows.iter().all(|row| well.1.contains(row)));
    let reasons: Vec<i32> = issues.iter().map(|issue| issue.reason).collect();
    assert_eq!(reasons, vec![QueryIssueReason::ShardUnavailable as i32]);

    // A bad copy fails the request, whichever copy reported it, told beside
    // the other copy's error.
    for (primary, replica) in [
        (Code::DataLoss, Code::Unavailable),
        (Code::Unavailable, Code::DataLoss),
    ] {
        fleet.faults.refuse("StreamSearch", primary);
        fleet.steady_calls.refuse("StreamSearch", replica);
        let failed = streamed(&coordinator, &fleet).await.unwrap_err();
        fleet.faults.heal();
        fleet.steady_calls.heal();
        assert_eq!(failed.code(), Code::DataLoss, "{failed}");
        assert_eq!(
            failed.message().matches("refused by the test").count(),
            2,
            "both copies: {failed}"
        );
    }

    // A replica that never answers runs out the shard timeout the copies
    // share, and the primary's bad copy still stands.
    fleet.faults.refuse("StreamSearch", Code::DataLoss);
    fleet.steady_calls.hang("StreamSearch");
    let failed = streamed(&coordinator, &fleet).await.unwrap_err();
    fleet.faults.heal();
    fleet.steady_calls.heal();
    assert_eq!(failed.code(), Code::DataLoss, "{failed}");
    assert!(
        failed.message().contains("exceeded the shard timeout"),
        "{failed}"
    );
}
