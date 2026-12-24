//! A streamed plain search fails over to a shard's replica as the unary
//! fan-out does: when its primary fails before sending anything, when it
//! fails in the middle of its scan after some of its rows were merged and
//! had raised the floor, and when it is down for every call, the backend
//! read included. The answer is the whole one, with no row twice, under a
//! `REPLICA_FAILOVER` warning. A refusal leaves the replica unasked, and
//! two failed copies are weighed together.
//!
//! On a paused clock (`common/in_process_node.rs`): a shard timeout runs out
//! once every copy that answers has answered, however slow the machine is.

use super::*;
use common::in_process_node::after;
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
        shard_timeout_ms: Some(SHARD_TIMEOUT_MS),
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

#[tokio::test(start_paused = true)]
async fn a_replica_answers_for_a_streamed_primary_that_fails_before_sending_anything() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated();
    let well = after(0, streamed(&coordinator, &fleet)).await.unwrap();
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
        let told = after(0, streamed(&coordinator, &fleet)).await.unwrap();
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

#[tokio::test(start_paused = true)]
async fn a_replica_finishes_the_scan_of_a_primary_that_fails_after_its_rows_were_merged() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated();
    let well = after(0, streamed(&coordinator, &fleet)).await.unwrap();
    assert_eq!(well.0, QueryStatus::Success as i32);
    for code in [Code::Unavailable, Code::Internal] {
        fleet.faults.fail_after_rows(code);
        let asked = fleet.steady_calls.calls("StreamSearch");
        let told = after(0, streamed(&coordinator, &fleet)).await.unwrap();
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
    let (status, rows, covered, _) = after(0, streamed(&fleet.coordinator(), &fleet))
        .await
        .unwrap();
    fleet.faults.heal();
    assert_eq!(status, QueryStatus::Warn as i32);
    assert_eq!(covered, kept_part_of_shard_1());
    assert!(rows.iter().all(|row| well.1.contains(row)));
}

#[tokio::test(start_paused = true)]
async fn a_replica_answers_for_a_streamed_primary_that_is_down_for_every_call() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated();
    let well = after(0, streamed(&coordinator, &fleet)).await.unwrap();
    // The backend read that opens the search fails over first, then the
    // scan itself: the whole answer, with one failover warning per stage.
    fleet.faults.take_down(Code::Unavailable);
    let (status, rows, covered, issues) = after(0, streamed(&coordinator, &fleet)).await.unwrap();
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

#[tokio::test(start_paused = true)]
async fn a_streamed_primary_that_refuses_the_request_leaves_its_replica_unasked() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated();
    for code in [
        Code::InvalidArgument,
        Code::PermissionDenied,
        Code::FailedPrecondition,
    ] {
        fleet.faults.refuse("StreamSearch", code);
        let refused = after(0, streamed(&coordinator, &fleet)).await.unwrap_err();
        fleet.faults.heal();
        assert_eq!(refused.code(), code, "{refused}");
        assert_eq!(fleet.steady_calls.calls("StreamSearch"), 0, "{code:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn both_streamed_copies_failing_are_weighed_together() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated();
    let well = after(0, streamed(&coordinator, &fleet)).await.unwrap();

    // Both away: the request, which accepts a partial answer, goes on
    // without the shard, keeping what the primary had sent.
    fleet.faults.fail_after_rows(Code::Unavailable);
    fleet.steady_calls.refuse("StreamSearch", Code::Unavailable);
    let (status, rows, covered, issues) = after(0, streamed(&coordinator, &fleet)).await.unwrap();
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
        let failed = after(0, streamed(&coordinator, &fleet)).await.unwrap_err();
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
    let failed = after(SHARD_TIMEOUT_MS, streamed(&coordinator, &fleet))
        .await
        .unwrap_err();
    fleet.faults.heal();
    fleet.steady_calls.heal();
    assert_eq!(failed.code(), Code::DataLoss, "{failed}");
    assert!(
        failed.message().contains("exceeded the shard timeout"),
        "{failed}"
    );
    // The fleet's health holds the shard's joint error, not a timeout alone.
    let (_, targets) = replica_failover::health(&coordinator).await;
    let standing = targets.iter().map(|(_, _, reason)| *reason);
    assert!(
        !standing
            .clone()
            .any(|reason| reason == QueryIssueReason::ShardTimeout),
        "{:?}",
        standing.collect::<Vec<_>>()
    );
}

async fn ask_with(
    coordinator: &CoordinatorServiceImpl,
    fleet: &FaultyFleet,
    shape: impl FnOnce(&mut SearchRequest),
) -> pipestream_search::pb::SearchResponse {
    let mut request = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k: 8,
        vector: fleet.qvec.clone(),
        shard_timeout_ms: Some(SHARD_TIMEOUT_MS),
        ..Default::default()
    };
    shape(&mut request);
    let coordinator = coordinator.clone().with_stream_search(true);
    let answer = coordinator.search(Request::new(request)).await;
    answer.unwrap().into_inner()
}

/// The replica resolves the rerank candidates of the shard it answers for.
#[tokio::test(start_paused = true)]
async fn a_failed_over_shard_resolves_its_rerank_candidates_on_the_replica() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated();
    let rerank = |request: &mut SearchRequest| request.include_rerank_candidate = true;
    let well = after(0, ask_with(&coordinator, &fleet, rerank)).await;
    assert!(well.hits.iter().all(|hit| hit.rerank_candidate.is_some()));
    for fault in ["refuse", "after rows"] {
        match fault {
            "refuse" => fleet.faults.refuse("StreamSearch", Code::Unavailable),
            _ => fleet.faults.fail_after_rows(Code::Unavailable),
        }
        let told = after(0, ask_with(&coordinator, &fleet, rerank)).await;
        fleet.faults.heal();
        assert_eq!(told.hits, well.hits, "{fault}");
        assert_eq!(told.coverage, coverage(2, 2, 0), "{fault}");
        let reasons: Vec<i32> = told.issues.iter().map(|issue| issue.reason).collect();
        assert_eq!(reasons, vec![QueryIssueReason::ReplicaFailover as i32]);
    }
}

/// The stats name the copy whose rows are in the answer.
#[tokio::test(start_paused = true)]
async fn the_stats_of_a_failed_over_shard_say_its_replica_served_it() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated();
    let stats = |request: &mut SearchRequest| request.include_shard_stats = true;
    let served = |answer: &pipestream_search::pb::SearchResponse| {
        let dense = QueryStage::Dense as i32;
        let of_scan = answer.shard_stats.iter().filter(|s| s.stage == dense);
        of_scan
            .map(|stats| (stats.shard, stats.served_by_replica, stats.target.clone()))
            .collect::<Vec<_>>()
    };
    let well = after(0, ask_with(&coordinator, &fleet, stats)).await;
    let shard_0 = (0, false, fleet.shard_0.clone());
    let primary = (1, false, fleet.primary.clone());
    assert_eq!(served(&well), vec![shard_0.clone(), primary]);
    fleet.faults.fail_after_rows(Code::Unavailable);
    let told = after(0, ask_with(&coordinator, &fleet, stats)).await;
    let replica = (1, true, fleet.steady.clone());
    assert_eq!(served(&told), vec![shard_0, replica]);
}

/// A grouped answer keeps the primary's chunks when the replica fails
/// before sending any, and equals the well one when the replica answers.
#[tokio::test(start_paused = true)]
async fn a_grouped_search_fails_over_and_keeps_the_primarys_chunks_when_both_copies_fail() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated();
    let grouped = |request: &mut SearchRequest| request.collapse_parents = true;
    let well = after(0, ask_with(&coordinator, &fleet, grouped)).await;
    let from_1 = |answer: &pipestream_search::pb::SearchResponse| {
        let of_1 = |hit: &&ScoredHit| hit.vector_id >= SHARD_DOCS as u64;
        answer.hits.iter().filter(of_1).count()
    };
    assert!(from_1(&well) > 0);
    fleet.faults.fail_after_rows(Code::Unavailable);
    let told = after(0, ask_with(&coordinator, &fleet, grouped)).await;
    assert_eq!((&told.hits, &told.groups), (&well.hits, &well.groups));
    fleet.steady_calls.refuse("StreamSearch", Code::Unavailable);
    let told = after(0, ask_with(&coordinator, &fleet, grouped)).await;
    fleet.faults.heal();
    fleet.steady_calls.heal();
    assert_eq!(told.coverage, kept_part_of_shard_1());
    assert!(from_1(&told) > 0, "the primary's chunks: {:?}", told.hits);
}
