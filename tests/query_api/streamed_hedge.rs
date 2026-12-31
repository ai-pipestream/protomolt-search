//! A streamed plain search hedges a slow shard as the unary fan-out does:
//! once the hedge delay passes with nothing from a shard's primary, its
//! replica is opened beside it, and the first copy to send anything answers
//! for the shard. The other copy is stopped, and nothing it sends counts, so
//! the answer is the whole one with no row twice and no floor of the loser.
//!
//! On a paused clock (`common/in_process_node.rs`): each wait is exactly the
//! delay a test sets, however slow the machine is.

use super::*;
use common::in_process_node::after;
use pipestream_search::coordinator::FanoutLimits;
use pipestream_search::pb::{QueryIssueReason, QueryStatus, ScoredHit};
use std::time::Duration;
use tonic::Code;

const HEDGE_MS: u32 = 30;
const HEDGE: Duration = Duration::from_millis(HEDGE_MS as u64);

/// What a streamed plain search says of itself: status, rows, coverage and
/// issue reasons.
type Told = (
    i32,
    Vec<(u64, u32)>,
    Option<pipestream_search::pb::QueryCoverage>,
    Vec<i32>,
);

fn hedged(fleet: &FaultyFleet, hedge_delay: Option<Duration>) -> CoordinatorServiceImpl {
    fleet
        .replicated()
        .with_limits(FanoutLimits {
            hedge_delay,
            ..Default::default()
        })
        .with_stream_search(true)
}

async fn streamed(
    coordinator: &CoordinatorServiceImpl,
    fleet: &FaultyFleet,
    shard_timeout_ms: u32,
) -> Told {
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k: 8,
        vector: fleet.qvec.clone(),
        shard_timeout_ms: Some(shard_timeout_ms),
        ..Default::default()
    };
    let answer = coordinator
        .search(Request::new(request))
        .await
        .unwrap()
        .into_inner();
    let score = |hit: &ScoredHit| (hit.vector_id, hit.score.to_bits());
    let rows = answer.hits.iter().map(score).collect();
    let reasons = answer.issues.iter().map(|issue| issue.reason).collect();
    (answer.status, rows, answer.coverage, reasons)
}

fn replica_calls(fleet: &FaultyFleet) -> usize {
    fleet.steady_calls.calls("StreamSearch")
}

#[tokio::test(start_paused = true)]
async fn a_fast_replica_answers_for_a_slow_streamed_primary() {
    let fleet = FaultyFleet::start().await;
    let coordinator = hedged(&fleet, Some(HEDGE));
    let well = after(0, streamed(&coordinator, &fleet, 5_000)).await;
    assert_eq!(well.0, QueryStatus::Success as i32);
    assert_eq!(well.1.len(), 8);
    fleet
        .faults
        .slow_start("StreamSearch", Duration::from_millis(2_000));
    let asked = replica_calls(&fleet);
    let told = after(HEDGE_MS, streamed(&coordinator, &fleet, 5_000)).await;
    fleet.faults.heal();
    assert_eq!(replica_calls(&fleet), asked + 1, "the replica raced once");
    // A copy that won a race is not a failover, and is named: it could lack rows.
    let named = vec![QueryIssueReason::ReplicaAnswered as i32];
    let expected = (QueryStatus::Warn as i32, well.1, well.2, named);
    assert_eq!(told, expected, "the whole answer, no row twice");
}

#[tokio::test(start_paused = true)]
async fn a_primary_that_sends_first_answers_and_the_late_replica_counts_for_nothing() {
    let fleet = FaultyFleet::start().await;
    let coordinator = hedged(&fleet, Some(HEDGE));
    let well = after(0, streamed(&coordinator, &fleet, 5_000)).await;
    // Both copies slow, the primary less so: it wins the race, and the
    // replica that would answer later is stopped.
    fleet
        .faults
        .slow_start("StreamSearch", Duration::from_millis(150));
    fleet
        .steady_calls
        .slow_start("StreamSearch", Duration::from_millis(600));
    let asked = replica_calls(&fleet);
    let told = after(150, streamed(&coordinator, &fleet, 5_000)).await;
    assert_eq!(replica_calls(&fleet), asked + 1, "the replica raced");
    assert_eq!(told, well, "the primary's whole answer, no row twice");
    // The replica's late answer, had it gone anywhere, has had time to.
    tokio::time::sleep(Duration::from_millis(700)).await;
    fleet.faults.heal();
    fleet.steady_calls.heal();
    assert_eq!(streamed(&coordinator, &fleet, 5_000).await, well);
}

#[tokio::test(start_paused = true)]
async fn two_slow_copies_share_the_shard_timeout() {
    let fleet = FaultyFleet::start().await;
    let coordinator = hedged(&fleet, Some(HEDGE));
    let slow = Duration::from_millis(2_000);
    fleet.faults.slow_start("StreamSearch", slow);
    fleet.steady_calls.slow_start("StreamSearch", slow);
    let asked = replica_calls(&fleet);
    let call = streamed(&coordinator, &fleet, SHARD_TIMEOUT_MS);
    let (status, rows, covered, reasons) = after(SHARD_TIMEOUT_MS, call).await;
    fleet.faults.heal();
    fleet.steady_calls.heal();
    assert_eq!(replica_calls(&fleet), asked + 1, "the replica raced");
    assert_eq!(status, QueryStatus::Warn as i32);
    let timed_out = pipestream_search::pb::QueryCoverage {
        timed_out: true,
        ..coverage(2, 1, 1).unwrap()
    };
    assert_eq!(covered, Some(timed_out), "shard 1 missing");
    assert_eq!(reasons, vec![QueryIssueReason::ShardTimeout as i32]);
    assert!(rows.len() <= 8);
}

#[tokio::test(start_paused = true)]
async fn a_replica_that_fails_in_the_race_leaves_the_shard_to_its_primary() {
    let fleet = FaultyFleet::start().await;
    let coordinator = hedged(&fleet, Some(HEDGE));
    let well = after(0, streamed(&coordinator, &fleet, 5_000)).await;
    fleet
        .faults
        .slow_start("StreamSearch", Duration::from_millis(200));
    fleet.steady_calls.refuse("StreamSearch", Code::Unavailable);
    let told = after(200, streamed(&coordinator, &fleet, 5_000)).await;
    fleet.faults.heal();
    fleet.steady_calls.heal();
    assert_eq!(told, well);
}

#[tokio::test(start_paused = true)]
async fn a_replica_error_stands_when_its_primary_never_answers() {
    let fleet = FaultyFleet::start().await;
    let coordinator = hedged(&fleet, Some(HEDGE));
    fleet.faults.hang("StreamSearch");
    fleet.steady_calls.refuse("StreamSearch", Code::DataLoss);
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k: 8,
        vector: fleet.qvec.clone(),
        shard_timeout_ms: Some(SHARD_TIMEOUT_MS),
        ..Default::default()
    };
    let call = coordinator.search(Request::new(request));
    let failed = after(SHARD_TIMEOUT_MS, call).await.unwrap_err();
    fleet.faults.heal();
    fleet.steady_calls.heal();
    assert_eq!(failed.code(), Code::DataLoss, "{failed}");
    assert!(
        failed.message().contains("exceeded the shard timeout"),
        "both copies: {failed}"
    );
}

#[tokio::test(start_paused = true)]
async fn without_a_hedge_delay_a_slow_primary_is_waited_for() {
    let fleet = FaultyFleet::start().await;
    let coordinator = hedged(&fleet, None);
    let well = after(0, streamed(&coordinator, &fleet, 5_000)).await;
    fleet
        .faults
        .slow_start("StreamSearch", Duration::from_millis(200));
    let asked = replica_calls(&fleet);
    let told = after(200, streamed(&coordinator, &fleet, 5_000)).await;
    fleet.faults.heal();
    assert_eq!(replica_calls(&fleet), asked, "no hedge");
    assert_eq!(told, well);
}

/// A primary that refuses the request itself has answered it: the racing
/// replica does not turn the refusal into an answer.
#[tokio::test(start_paused = true)]
async fn a_primary_that_refuses_the_request_in_the_race_still_refuses_it() {
    let fleet = FaultyFleet::start().await;
    let coordinator = hedged(&fleet, Some(HEDGE));
    let late = Duration::from_millis(100);
    fleet
        .faults
        .refuse_late("StreamSearch", late, Code::PermissionDenied);
    fleet
        .steady_calls
        .slow_start("StreamSearch", Duration::from_millis(500));
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k: 8,
        vector: fleet.qvec.clone(),
        shard_timeout_ms: Some(5_000),
        ..Default::default()
    };
    let asked = replica_calls(&fleet);
    let call = coordinator.search(Request::new(request));
    let refused = after(100, call).await.unwrap_err();
    assert_eq!(replica_calls(&fleet), asked + 1, "the replica raced");
    assert_eq!(refused.code(), Code::PermissionDenied, "{refused}");
}

/// A replica that won the race and then breaks leaves the shard to its
/// primary, which was only slower: asked again when the replica breaks, it
/// answers in full, also a request that refuses a partial answer.
#[tokio::test(start_paused = true)]
async fn a_replica_that_wins_and_then_breaks_gives_the_shard_back_to_its_primary() {
    let fleet = FaultyFleet::start().await;
    let coordinator = hedged(&fleet, Some(HEDGE));
    let well = after(0, streamed(&coordinator, &fleet, 5_000)).await;
    let slow = Duration::from_millis(100);
    fleet.faults.slow_start("StreamSearch", slow);
    fleet.steady_calls.fail_after_rows(Code::Unavailable);
    for strict in [false, true] {
        let coordinator = coordinator.clone().with_allow_partial_results(!strict);
        let asked = (replica_calls(&fleet), fleet.faults.calls("StreamSearch"));
        let told = after(HEDGE_MS + 100, streamed(&coordinator, &fleet, 5_000)).await;
        assert_eq!(replica_calls(&fleet), asked.0 + 1, "the replica raced once");
        assert_eq!(
            fleet.faults.calls("StreamSearch"),
            asked.1 + 2,
            "the primary raced, and was asked again"
        );
        assert_eq!(told, well, "strict={strict}: the primary's whole answer");
    }
}

/// When the primary fails as well, the shard is lost with the errors of
/// both, and is not asked a third time.
#[tokio::test(start_paused = true)]
async fn a_shard_whose_winning_replica_and_primary_both_break_is_lost() {
    let fleet = FaultyFleet::start().await;
    let coordinator = hedged(&fleet, Some(HEDGE));
    fleet.faults.refuse_late(
        "StreamSearch",
        Duration::from_millis(100),
        Code::Unavailable,
    );
    fleet.steady_calls.fail_after_rows(Code::Unavailable);
    let asked = (replica_calls(&fleet), fleet.faults.calls("StreamSearch"));
    let call = streamed(&coordinator, &fleet, 5_000);
    let (status, rows, covered, reasons) = after(HEDGE_MS + 100, call).await;
    assert_eq!(replica_calls(&fleet), asked.0 + 1);
    assert_eq!(fleet.faults.calls("StreamSearch"), asked.1 + 2);
    assert_eq!(status, QueryStatus::Warn as i32);
    let covered = covered.unwrap();
    assert_eq!((covered.shards_complete, covered.shards_partial), (1, 1));
    assert_eq!(rows.len(), 8, "the replica's rows, which raised the floor");
    assert_eq!(reasons, vec![QueryIssueReason::ShardUnavailable as i32]);
}

/// A primary that failed in the race is not asked again when the replica
/// that took over fails too.
#[tokio::test(start_paused = true)]
async fn a_primary_that_failed_in_the_race_is_not_asked_again() {
    let fleet = FaultyFleet::start().await;
    let coordinator = hedged(&fleet, Some(HEDGE));
    let (away, late) = (Code::Unavailable, Duration::from_millis);
    fleet.faults.refuse_late("StreamSearch", late(50), away);
    fleet
        .steady_calls
        .refuse_late("StreamSearch", late(80), away);
    let asked = (replica_calls(&fleet), fleet.faults.calls("StreamSearch"));
    let call = streamed(&coordinator, &fleet, 5_000);
    let (status, _, covered, _) = after(HEDGE_MS + 80, call).await;
    assert_eq!(replica_calls(&fleet), asked.0 + 1);
    assert_eq!(fleet.faults.calls("StreamSearch"), asked.1 + 1);
    assert_eq!(status, QueryStatus::Warn as i32);
    assert_eq!(covered, coverage(2, 1, 1), "shard 1 missing");
}

/// The hedge's replica answers first and then stops in the middle of its rows. It is the
/// replica that failed, so the search starts over on the primary, which was only slow.
#[tokio::test(start_paused = true)]
async fn a_replica_that_won_the_race_and_stops_sends_the_search_to_the_primary() {
    let fleet = FaultyFleet::start().await;
    let whole = streamed(&hedged(&fleet, None), &fleet, 1_000).await;
    let coordinator = hedged(&fleet, Some(HEDGE));
    let slow = Duration::from_millis(300);
    fleet.faults.slow_start("StreamSearch", slow);
    fleet.steady_calls.stall_after_rows();
    let (_, rows, coverage, reasons) = streamed(&coordinator, &fleet, 1_000).await;
    assert_eq!(rows, whole.1);
    assert_eq!(coverage, whole.2);
    assert!(!reasons.is_empty(), "the answer tells that it started over");
}
