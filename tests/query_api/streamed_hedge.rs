//! A streamed plain search hedges a slow shard as the unary fan-out does:
//! once the hedge delay passes with nothing from a shard's primary, its
//! replica is opened beside it, and the first copy to send anything answers
//! for the shard. The other copy is stopped, and nothing it sends counts, so
//! the answer is the whole one with no row twice and no floor of the loser.

use super::*;
use pipestream_search::coordinator::FanoutLimits;
use pipestream_search::pb::{QueryIssueReason, QueryStatus, ScoredHit};
use std::time::{Duration, Instant};
use tonic::Code;

const HEDGE: Duration = Duration::from_millis(30);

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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fast_replica_answers_for_a_slow_streamed_primary() {
    let fleet = FaultyFleet::start().await;
    let coordinator = hedged(&fleet, Some(HEDGE));
    let well = streamed(&coordinator, &fleet, 5_000).await;
    assert_eq!(well.0, QueryStatus::Success as i32);
    assert_eq!(well.1.len(), 8);
    fleet
        .faults
        .slow_start("StreamSearch", Duration::from_millis(2_000));
    let asked = replica_calls(&fleet);
    let started = Instant::now();
    let told = streamed(&coordinator, &fleet, 5_000).await;
    let took = started.elapsed();
    fleet.faults.heal();
    assert_eq!(replica_calls(&fleet), asked + 1, "the replica raced once");
    assert!(
        took < Duration::from_millis(1_500),
        "not waited out: {took:?}"
    );
    // A copy that won a race is not a failover: no row is missing.
    assert_eq!(told, well, "the whole answer, no row twice");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_primary_that_sends_first_answers_and_the_late_replica_counts_for_nothing() {
    let fleet = FaultyFleet::start().await;
    let coordinator = hedged(&fleet, Some(HEDGE));
    let well = streamed(&coordinator, &fleet, 5_000).await;
    // Both copies slow, the primary less so: it wins the race, and the
    // replica that would answer later is stopped.
    fleet
        .faults
        .slow_start("StreamSearch", Duration::from_millis(150));
    fleet
        .steady_calls
        .slow_start("StreamSearch", Duration::from_millis(600));
    let asked = replica_calls(&fleet);
    let told = streamed(&coordinator, &fleet, 5_000).await;
    assert_eq!(replica_calls(&fleet), asked + 1, "the replica raced");
    assert_eq!(told, well, "the primary's whole answer, no row twice");
    // The replica's late answer, had it gone anywhere, has had time to.
    tokio::time::sleep(Duration::from_millis(700)).await;
    fleet.faults.heal();
    fleet.steady_calls.heal();
    assert_eq!(streamed(&coordinator, &fleet, 5_000).await, well);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_slow_copies_share_the_shard_timeout() {
    let fleet = FaultyFleet::start().await;
    let coordinator = hedged(&fleet, Some(HEDGE));
    let slow = Duration::from_millis(2_000);
    fleet.faults.slow_start("StreamSearch", slow);
    fleet.steady_calls.slow_start("StreamSearch", slow);
    let asked = replica_calls(&fleet);
    let (status, rows, covered, reasons) = streamed(&coordinator, &fleet, 300).await;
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_fails_in_the_race_leaves_the_shard_to_its_primary() {
    let fleet = FaultyFleet::start().await;
    let coordinator = hedged(&fleet, Some(HEDGE));
    let well = streamed(&coordinator, &fleet, 5_000).await;
    fleet
        .faults
        .slow_start("StreamSearch", Duration::from_millis(200));
    fleet.steady_calls.refuse("StreamSearch", Code::Unavailable);
    let told = streamed(&coordinator, &fleet, 5_000).await;
    fleet.faults.heal();
    fleet.steady_calls.heal();
    assert_eq!(told, well);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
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
        shard_timeout_ms: Some(300),
        ..Default::default()
    };
    let failed = coordinator.search(Request::new(request)).await.unwrap_err();
    fleet.faults.heal();
    fleet.steady_calls.heal();
    assert_eq!(failed.code(), Code::DataLoss, "{failed}");
    assert!(
        failed.message().contains("exceeded the shard timeout"),
        "both copies: {failed}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_a_hedge_delay_a_slow_primary_is_waited_for() {
    let fleet = FaultyFleet::start().await;
    let coordinator = hedged(&fleet, None);
    let well = streamed(&coordinator, &fleet, 5_000).await;
    fleet
        .faults
        .slow_start("StreamSearch", Duration::from_millis(200));
    let asked = replica_calls(&fleet);
    let told = streamed(&coordinator, &fleet, 5_000).await;
    fleet.faults.heal();
    assert_eq!(replica_calls(&fleet), asked, "no hedge");
    assert_eq!(told, well);
}
