use std::time::Duration;

use super::*;
use crate::pb::{
    DocumentIdentity, DocumentVisibility, FieldPermissions, QueryCoverage, QueryIssue,
    QueryIssueReason, QueryResponse, QueryStatus,
};

const A: &str = "http://10.0.0.7:9000";
const B: &str = "http://10.0.0.8:9000";
const ELAPSED: Duration = Duration::from_millis(40);

/// A request that asked for shard stats, on which shard A answered three
/// rows and shard B timed out with one row kept.
fn request_with_a_shard_left_out(coordinator: &CoordinatorServiceImpl) -> CoordinatorServiceImpl {
    let asks = RequestAsks {
        allow_partial_results: Some(true),
        include_shard_stats: true,
        ..Default::default()
    };
    let request = coordinator
        .enter_request(asks, None)
        .unwrap()
        .expect("the coordinator serves no request yet");
    request.shard_answered(ShardReport {
        shard: 0,
        stage: QueryStage::Dense,
        by_replica: false,
        rows: 3,
        elapsed: ELAPSED,
    });
    let slow = Status::deadline_exceeded("stream to 10.0.0.8:9000 exceeded the shard timeout");
    let kept = KeptRows {
        held: vec![KeptRow {
            id: 7,
            identity: Some(Some(DocumentIdentity {
                document_key: b"doc-7".to_vec(),
                version: 1,
                chunk_ordinal: None,
            })),
        }],
        rows: 1,
        elapsed: ELAPSED,
        by_replica: false,
    };
    assert!(request.lose_shard_keeping(1, QueryStage::Dense, &slow, kept));
    request
}

fn fleet() -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::new(vec![A.into(), B.into()])
}

fn timed_out_issue(target: &str, detail: &str, rows_retained: u64) -> QueryIssue {
    QueryIssue {
        reason: QueryIssueReason::ShardTimeout as i32,
        stage: QueryStage::Dense as i32,
        shard: Some(1),
        target: target.into(),
        detail: detail.into(),
        rows_retained,
    }
}

const ONE_PARTIAL: QueryCoverage = QueryCoverage {
    shards_planned: 2,
    shards_complete: 1,
    shards_partial: 1,
    shards_missing: 0,
    timed_out: true,
};

#[test]
fn an_unrestricted_caller_reads_the_address_the_error_and_the_shard_stats() {
    let outcome = request_with_a_shard_left_out(&fleet())
        .disclosed_outcome()
        .unwrap();
    assert_eq!(outcome.status, QueryStatus::Warn);
    assert_eq!(outcome.coverage, ONE_PARTIAL);
    assert_eq!(
        outcome.issues,
        vec![timed_out_issue(
            B,
            "stream to 10.0.0.8:9000 exceeded the shard timeout",
            1
        )]
    );
    let stats: Vec<_> = outcome
        .shard_stats
        .iter()
        .map(|stats| (stats.shard, stats.target.as_str(), stats.rows_received))
        .collect();
    assert_eq!(stats, vec![(0, A, 3), (1, B, 1)]);
}

#[test]
fn a_caller_under_a_document_grant_or_field_permissions_reads_the_status_and_no_fleet_detail() {
    let mut granted = fleet();
    granted.document_visibility = Some(DocumentVisibility::default());
    let mut permitted = fleet();
    permitted.field_permissions =
        Some(crate::field_permissions::FieldScope::new(&FieldPermissions::default()).unwrap());
    for restricted in [granted, permitted] {
        let request = request_with_a_shard_left_out(&restricted);
        let mut response = QueryResponse::default();
        response.set_outcome(request.disclosed_outcome().unwrap());
        assert_eq!(response.status, QueryStatus::Warn as i32);
        assert_eq!(response.coverage, Some(ONE_PARTIAL));
        assert_eq!(response.issues, vec![timed_out_issue("", "", 0)]);
        assert!(response.shard_stats.is_empty());
    }
}

#[test]
fn redacting_a_responses_execution_keeps_its_status_counts_and_reasons() {
    let request = request_with_a_shard_left_out(&fleet());
    let mut response = QueryResponse::default();
    response.set_outcome(request.request_outcome().unwrap());
    assert!(!response.shard_stats.is_empty() && !response.issues[0].target.is_empty());
    crate::query_disclosure::redact_execution(&mut response);
    assert!(response.execution_details_redacted);
    assert_eq!(response.status, QueryStatus::Warn as i32);
    assert_eq!(response.coverage, Some(ONE_PARTIAL));
    assert_eq!(response.issues, vec![timed_out_issue("", "", 0)]);
    assert!(response.shard_stats.is_empty());
}

#[test]
fn a_shard_whose_failure_fails_the_request_is_marked_in_the_health_ledger() {
    let coordinator = fleet();
    let strict = RequestAsks {
        allow_partial_results: Some(false),
        ..Default::default()
    };
    let request = coordinator
        .enter_request(strict, None)
        .unwrap()
        .expect("the coordinator serves no request yet");
    let standing = |shard: &str| coordinator.health.standing(shard);
    let lost = |error: &Status| request.lose_shard(0, QueryStage::Dense, error, ELAPSED);
    assert!(!lost(&Status::data_loss("a broken segment")));
    assert_eq!(standing(A), None, "the error says nothing of its health");
    assert!(!lost(&Status::unavailable("connection refused")));
    assert_eq!(standing(A), Some(QueryIssueReason::ShardUnavailable));
    request.shard_failed(1, &Status::deadline_exceeded("the closing read"));
    assert_eq!(standing(B), Some(QueryIssueReason::ShardTimeout));
}

#[tokio::test(start_paused = true)]
async fn a_shard_call_that_fails_or_runs_out_its_time_marks_the_shards_health() {
    let coordinator = fleet();
    let strict = RequestAsks {
        allow_partial_results: Some(false),
        ..Default::default()
    };
    let request = coordinator
        .enter_request(strict, None)
        .unwrap()
        .expect("the coordinator serves no request yet");
    let standing = |shard: &str| coordinator.health.standing(shard);
    let soon = || tokio::time::Instant::now() + Duration::from_secs(1);
    let answer = async { Ok(tonic::Response::new(7u8)) };
    let answered = request.shard_call(0, soon()).answer("a read", answer).await;
    assert_eq!(answered.unwrap(), 7);
    assert_eq!(standing(A), None, "an answer leaves no mark");

    let refusal = async { Err::<tonic::Response<u8>, _>(Status::unavailable("away")) };
    let refused = request
        .shard_call(0, soon())
        .answer("a read", refusal)
        .await;
    assert_eq!(refused.unwrap_err().code(), tonic::Code::Unavailable);
    assert_eq!(standing(A), Some(QueryIssueReason::ShardUnavailable));
    assert_eq!(standing(B), None);

    let silence = std::future::pending::<Result<tonic::Response<u8>, Status>>();
    let silent = request
        .shard_call(1, soon())
        .answer("a read", silence)
        .await;
    let error = silent.unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    assert_eq!(error.message(), "a read exceeded the shard timeout");
    assert_eq!(standing(B), Some(QueryIssueReason::ShardTimeout));

    // A call on a clock of its own marks the shard through the same record.
    let other = fleet();
    let request = other.enter_request(Default::default(), None).unwrap();
    let request = request.expect("the coordinator serves no request yet");
    assert_eq!(request.shard_mark(0).noted(Ok(1u8)).unwrap(), 1);
    assert_eq!(other.health.standing(A), None);
    let away = request
        .shard_mark(0)
        .noted(Err::<u8, _>(Status::unavailable("away")));
    assert_eq!(away.unwrap_err().code(), tonic::Code::Unavailable);
    assert_eq!(
        other.health.standing(A),
        Some(QueryIssueReason::ShardUnavailable)
    );
}

#[tokio::test(start_paused = true)]
async fn a_shard_holds_what_the_identity_exchange_needs_to_the_query_deadline() {
    let asks = RequestAsks {
        shard_timeout_ms: Some(300),
        query_timeout_ms: Some(10_000),
        ..Default::default()
    };
    let request = fleet().enter_request(asks, None).unwrap();
    let request = request.expect("the coordinator serves no request yet");
    // The exchange asks a shard that finished first only once the others
    // have finished or run out the shard timeout, and has a clock of its
    // own: what the shard holds must outlast both.
    assert_eq!(request.fanout_timeout_ms(), 300);
    assert_eq!(request.identity_window_ms(), 10_000);
    tokio::time::advance(Duration::from_millis(4_000)).await;
    assert_eq!(request.identity_window_ms(), 6_000);
    let outside = fleet().identity_window_ms();
    assert_eq!(outside, 360_000, "three shard timeouts outside a request");
}

/// A search ends with the first shard that is silent, and drops its calls to the others.
/// Those whose time was over with it are silent too, except one it can do without.
#[tokio::test(start_paused = true)]
async fn a_silent_shard_tells_of_the_others_whose_calls_are_dropped() {
    let shards = [A, B, "http://10.0.0.9:9000", "http://10.0.0.10:9000"];
    let over = CoordinatorServiceImpl::new(shards.map(String::from).to_vec());
    let request = over.enter_request(RequestAsks::default(), None);
    let request = request.unwrap().expect("a new request");
    let now = tokio::time::Instant::now();
    let silence = || std::future::pending::<Result<Response<()>, Status>>();
    let call = |shard, seconds| request.shard_call(shard, now + Duration::from_secs(seconds));
    let (first, second, unneeded, later) = (call(0, 1), call(1, 1), call(2, 1), call(3, 2));
    let unneeded = unneeded.dispensable();
    let others = async {
        tokio::join!(
            second.answer("a read", silence()),
            unneeded.answer("a read", silence()),
            later.answer("a read", silence()),
        )
    };
    let ended = tokio::select! {
        biased;
        ended = first.answer("a read", silence()) => ended,
        _ = others => panic!("one of them has more time"),
    };
    assert_eq!(ended.unwrap_err().code(), tonic::Code::DeadlineExceeded);
    let scope = request.entered().unwrap();
    let shards = shards.into_iter().enumerate();
    let silent = shards.map(|(shard, address)| scope.waited_for(shard, address));
    assert_eq!(silent.collect::<Vec<_>>(), [true, true, false, false]);
}

/// A copy that answers in the moment its time ends has answered. It is not silent with
/// the one that never does.
#[tokio::test(start_paused = true)]
async fn an_answer_in_the_last_moment_is_not_a_silence() {
    let over = CoordinatorServiceImpl::new([A, B].map(String::from).to_vec());
    let request = over.enter_request(RequestAsks::default(), None);
    let request = request.unwrap().expect("a new request");
    let end = tokio::time::Instant::now() + Duration::from_secs(1);
    let in_time = async {
        tokio::time::sleep_until(end).await;
        Ok(Response::new(()))
    };
    let silence = std::future::pending::<Result<Response<()>, Status>>();
    let answered = request.shard_call(1, end).answer("a read", in_time).await;
    answered.expect("an answer in time");
    let late = request.shard_call(0, end).answer("a read", silence).await;
    late.unwrap_err();
    let scope = request.entered().unwrap();
    let silent = [scope.waited_for(0, A), scope.waited_for(1, B)];
    assert_eq!(silent, [true, false]);
}
