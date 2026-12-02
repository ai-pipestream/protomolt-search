use std::sync::Arc;
use std::time::Duration;

use tonic::Status;

use super::*;
use crate::coordinator::request_policy::RequestAsks;
use crate::coordinator::FanoutLimits;

const A: &str = "http://shard-a";
const B: &str = "http://shard-b";
const ELAPSED: Duration = Duration::from_millis(40);

fn scope_with(asks: RequestAsks, ledger: &Arc<HealthLedger>) -> RequestScope {
    let policy = RequestPolicy::resolve(asks, FanoutLimits::default(), true, None).unwrap();
    RequestScope::new(policy, vec![A.into(), B.into()], Arc::clone(ledger))
}

fn scope(asks: RequestAsks) -> RequestScope {
    scope_with(asks, &Arc::new(HealthLedger::default()))
}

fn strict() -> RequestAsks {
    RequestAsks {
        allow_partial_results: Some(false),
        ..Default::default()
    }
}

fn answered(scope: &RequestScope, shard: usize, target: &str, rows: u64) {
    scope.answered(ShardAnswer {
        shard,
        stage: QueryStage::Dense,
        target,
        rows,
        elapsed: ELAPSED,
    });
}

fn lose(scope: &RequestScope, shard: usize, error: &Status, retained: Vec<KeptRow>) {
    scope.lose(ShardLoss {
        shard,
        stage: QueryStage::Dense,
        target: [A, B][shard],
        error,
        rows: retained.len() as u64,
        retained,
        elapsed: ELAPSED,
    });
}

fn identity(key: &str) -> DocumentIdentity {
    DocumentIdentity {
        document_key: key.as_bytes().to_vec(),
        version: 1,
        chunk_ordinal: None,
    }
}

#[test]
fn every_shard_answering_in_full_is_success_with_full_coverage() {
    let scope = scope(RequestAsks::default());
    answered(&scope, 0, A, 3);
    answered(&scope, 1, B, 4);
    scope.require_an_answer().unwrap();
    let outcome = scope.outcome();
    assert_eq!(outcome.status, QueryStatus::Success);
    assert_eq!(
        outcome.coverage,
        QueryCoverage {
            shards_planned: 2,
            shards_complete: 2,
            ..Default::default()
        }
    );
    assert!(outcome.issues.is_empty() && outcome.shard_stats.is_empty());
    assert!(!scope.any_lost());
}

#[test]
fn a_timed_out_shard_with_kept_rows_is_partial_and_one_without_is_missing() {
    let scope = scope(RequestAsks::default());
    let slow = Status::deadline_exceeded("shard 0 exceeded the shard timeout");
    assert!(scope.may_lose(&slow));
    let kept = vec![KeptRow {
        id: 7,
        identity: Some(Some(identity("doc-7"))),
    }];
    lose(&scope, 0, &slow, kept);
    lose(&scope, 1, &Status::unavailable("refused"), Vec::new());
    assert!(scope.is_lost(0) && scope.is_lost(1) && scope.any_lost());
    assert!(scope.lost_target(A) && scope.lost_target(B));
    scope.require_an_answer().unwrap();
    let outcome = scope.outcome();
    assert_eq!(outcome.status, QueryStatus::Warn);
    assert_eq!(
        outcome.coverage,
        QueryCoverage {
            shards_planned: 2,
            shards_complete: 0,
            shards_partial: 1,
            shards_missing: 1,
            timed_out: true,
        }
    );
    assert_eq!(
        outcome.issues,
        vec![
            QueryIssue {
                reason: QueryIssueReason::ShardTimeout as i32,
                stage: QueryStage::Dense as i32,
                shard: Some(0),
                target: A.into(),
                detail: "shard 0 exceeded the shard timeout".into(),
                rows_retained: 1,
            },
            QueryIssue {
                reason: QueryIssueReason::ShardUnavailable as i32,
                stage: QueryStage::Dense as i32,
                shard: Some(1),
                target: B.into(),
                detail: "refused".into(),
                rows_retained: 0,
            },
        ]
    );
}

#[test]
fn a_strict_request_and_a_fatal_error_never_lose_a_shard() {
    let slow = Status::deadline_exceeded("slow");
    assert!(!scope(strict()).may_lose(&slow));
    let lenient = scope(RequestAsks::default());
    for fatal in [
        Status::permission_denied("no"),
        Status::unauthenticated("who"),
        Status::invalid_argument("bad CEL"),
        Status::failed_precondition("fingerprint mismatch"),
        Status::data_loss("bad page"),
        Status::internal("bug"),
        Status::cancelled("gone"),
    ] {
        assert!(!lenient.may_lose(&fatal), "{:?}", fatal.code());
    }
    for degradable in [
        Status::deadline_exceeded("slow"),
        Status::unavailable("away"),
        Status::resource_exhausted("full"),
    ] {
        assert!(lenient.may_lose(&degradable), "{:?}", degradable.code());
    }
}

#[test]
fn a_request_none_of_whose_shards_answered_fails_with_the_last_cause() {
    let scope = scope(RequestAsks::default());
    scope.require_an_answer().unwrap();
    lose(&scope, 0, &Status::unavailable("refused"), Vec::new());
    let error = scope.require_an_answer().unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert_eq!(
        error.message(),
        "none of the 1 shards the query asked answered: refused"
    );
    answered(&scope, 1, B, 2);
    scope.require_an_answer().unwrap();

    let all_slow = self::scope(RequestAsks::default());
    let slow = Status::deadline_exceeded("slow");
    lose(&all_slow, 0, &slow, Vec::new());
    lose(&all_slow, 1, &slow, Vec::new());
    let error = all_slow.require_an_answer().unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");

    let all_busy = self::scope(RequestAsks::default());
    let busy = Status::resource_exhausted("busy");
    lose(&all_busy, 0, &busy, Vec::new());
    lose(&all_busy, 1, &busy, Vec::new());
    let error = all_busy.require_an_answer().unwrap_err();
    assert_eq!(error.code(), tonic::Code::ResourceExhausted, "{error}");

    let mixed = self::scope(RequestAsks::default());
    lose(&mixed, 0, &busy, Vec::new());
    lose(&mixed, 1, &slow, Vec::new());
    let error = mixed.require_an_answer().unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
}

#[test]
fn a_route_that_needs_every_shard_holds_the_request_to_whole_answers() {
    let scope = scope(RequestAsks::default());
    let away = Status::unavailable("away");
    assert!(scope.allows_partial() && scope.may_lose(&away));
    scope.failover(1, QueryStage::Dense, &away);
    scope.require_every_shard("browse").unwrap();
    assert!(!scope.allows_partial() && !scope.may_lose(&away));
    let partial = QueryStatus::Warn as i32;
    let below = scope.below(0, partial, None, vec![QueryIssue::default()]);
    assert_eq!(below.unwrap_err().code(), tonic::Code::Internal);

    // A stage that reads once the rows are merged keeps the shards the
    // request still has, whatever it lost before.
    let merged = self::scope(RequestAsks::default());
    lose(&merged, 0, &away, Vec::new());
    assert!(merged.may_lose(&away));
    merged.hold_shards();
    assert!(!merged.allows_partial() && !merged.may_lose(&away));
    assert_eq!(merged.outcome().status, QueryStatus::Warn);

    let already = self::scope(RequestAsks::default());
    lose(&already, 1, &Status::deadline_exceeded("slow"), Vec::new());
    let error = already.require_every_shard("browse").unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    assert_eq!(
        error.message(),
        "browse needs every shard, and shard 1 stopped answering earlier in this request: slow"
    );
}

#[test]
fn a_replica_answer_is_a_warning_with_complete_coverage_even_for_a_strict_request() {
    let ledger = Arc::new(HealthLedger::default());
    let scope = scope_with(strict(), &ledger);
    scope.failover(
        1,
        QueryStage::Dense,
        &Status::unavailable("primary refused"),
    );
    answered(&scope, 0, A, 2);
    answered(&scope, 1, "http://replica-b", 2);
    let outcome = scope.outcome();
    assert_eq!(outcome.status, QueryStatus::Warn);
    assert_eq!(outcome.coverage.shards_complete, 2);
    assert!(!outcome.coverage.timed_out);
    assert_eq!(
        outcome.issues,
        vec![QueryIssue {
            reason: QueryIssueReason::ReplicaFailover as i32,
            stage: QueryStage::Dense as i32,
            shard: Some(1),
            target: B.into(),
            detail: "primary refused".into(),
            rows_retained: 0,
        }]
    );
    assert_eq!(
        ledger.standing(B),
        Some(QueryIssueReason::ReplicaFailover),
        "a replica's answer does not clear the primary"
    );
    assert_eq!(ledger.standing(A), None);
}

#[test]
fn shard_stats_are_recorded_only_when_asked_for() {
    let asks = RequestAsks {
        include_shard_stats: true,
        ..Default::default()
    };
    let scope = scope(asks);
    answered(&scope, 0, A, 5);
    answered(&scope, 1, "http://replica-b", 6);
    lose(&scope, 1, &Status::deadline_exceeded("slow"), Vec::new());
    let stats = scope.outcome().shard_stats;
    assert_eq!(stats.len(), 3);
    assert_eq!(
        (stats[0].shard, stats[0].status, stats[0].rows_received),
        (0, QueryStatus::Success as i32, 5)
    );
    assert!(!stats[0].served_by_replica && stats[1].served_by_replica);
    assert_eq!(stats[1].target, "http://replica-b");
    assert_eq!(
        (stats[2].shard, stats[2].status, stats[2].target.as_str()),
        (1, QueryStatus::Failed as i32, B)
    );
    assert!((stats[0].elapsed_ms - 40.0).abs() < 1e-3);
}

#[test]
fn a_kept_row_keeps_its_identity_and_refuses_a_stage_that_needs_its_shard() {
    let scope = scope(RequestAsks::default());
    let kept = vec![
        KeptRow {
            id: 7,
            identity: Some(Some(identity("doc-7"))),
        },
        KeptRow {
            id: 8,
            identity: Some(None),
        },
    ];
    lose(&scope, 0, &Status::deadline_exceeded("slow"), kept);
    let mut ids = vec![7, 8, 9];
    let identities = scope.kept_identities(&mut ids).unwrap();
    assert_eq!(ids, vec![9], "rows of answering shards are still to read");
    assert_eq!(identities[&7], Some(identity("doc-7")));
    assert_eq!(identities[&8], None);
    scope.refuse_retained(&[9, 10], "stored values").unwrap();
    let error = scope.refuse_retained(&[9, 8], "stored values").unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert!(error.message().starts_with("stored values needs row 8,"));
}

#[test]
fn a_kept_row_that_arrived_without_an_identity_cannot_be_presented() {
    let scope = scope(RequestAsks::default());
    let kept = vec![KeptRow {
        id: 7,
        identity: None,
    }];
    lose(&scope, 0, &Status::deadline_exceeded("slow"), kept);
    let error = scope.kept_identities(&mut vec![7]).unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert!(error
        .message()
        .starts_with("document identity needs row 7,"));
}

fn below_issue(reason: QueryIssueReason) -> QueryIssue {
    QueryIssue {
        reason: reason as i32,
        stage: QueryStage::Dense as i32,
        shard: Some(2),
        target: "http://child-2".into(),
        detail: "child 2 timed out".into(),
        rows_retained: 3,
    }
}

#[test]
fn a_relays_coverage_counts_in_place_of_its_one_shard_and_its_issues_take_its_index() {
    let ledger = Arc::new(HealthLedger::default());
    let scope = scope_with(RequestAsks::default(), &ledger);
    let below = QueryCoverage {
        shards_planned: 3,
        shards_complete: 2,
        shards_partial: 1,
        shards_missing: 0,
        timed_out: true,
    };
    let issue = below_issue(QueryIssueReason::ShardTimeout);
    let warn = QueryStatus::Warn as i32;
    scope
        .below(1, warn, Some(below), vec![issue.clone()])
        .unwrap();
    answered(&scope, 0, A, 1);
    answered(&scope, 1, B, 5);
    let outcome = scope.outcome();
    assert_eq!(outcome.status, QueryStatus::Warn);
    assert_eq!(
        outcome.coverage,
        QueryCoverage {
            shards_planned: 4,
            shards_complete: 3,
            shards_partial: 1,
            shards_missing: 0,
            timed_out: true,
        }
    );
    assert_eq!(
        outcome.issues,
        vec![QueryIssue {
            shard: Some(1),
            ..issue
        }]
    );
    assert!(!scope.is_lost(1), "the relay itself still answers");
    // The relay answered, and is not well: a probe does not clear what its
    // answer said of the shard below it. A whole answer after it does.
    ledger.probe_ok(B);
    let late = Some(QueryIssueReason::ShardTimeout);
    assert_eq!((ledger.standing(A), ledger.standing(B)), (None, late));
    let again = scope_with(RequestAsks::default(), &ledger);
    let whole = (QueryStatus::Success as i32, QueryCoverage::default());
    again.below(1, whole.0, Some(whole.1), Vec::new()).unwrap();
    answered(&again, 1, B, 5);
    assert_eq!(ledger.standing(B), None);
}

#[test]
fn a_shard_may_report_itself_partial_only_with_causes_and_only_when_allowed() {
    let warn = QueryStatus::Warn as i32;
    let success = QueryStatus::Success as i32;
    let issue = below_issue(QueryIssueReason::ShardTimeout);
    let lenient = scope(RequestAsks::default());
    lenient.below(0, success, None, Vec::new()).unwrap();
    for (status, issues) in [
        (warn, Vec::new()),
        (success, vec![issue.clone()]),
        (QueryStatus::Failed as i32, vec![issue.clone()]),
        (QueryStatus::Unspecified as i32, Vec::new()),
    ] {
        let error = lenient.below(0, status, None, issues).unwrap_err();
        assert_eq!(error.code(), tonic::Code::Internal, "status {status}");
    }
    let error = scope(strict())
        .below(0, warn, None, vec![issue])
        .unwrap_err();
    assert!(error.message().ends_with("refuses a partial answer"));
}

#[tokio::test(start_paused = true)]
async fn a_fanout_waits_the_shard_timeout_but_never_past_the_requests_fanout_budget() {
    let asks = RequestAsks {
        shard_timeout_ms: Some(400),
        query_timeout_ms: Some(1_000),
        ..Default::default()
    };
    let scope = scope(asks);
    let start = tokio::time::Instant::now();
    assert_eq!(scope.query_deadline(), start + Duration::from_millis(1_000));
    assert_eq!(scope.fanout_deadline(), start + Duration::from_millis(400));
    tokio::time::advance(Duration::from_millis(300)).await;
    assert_eq!(scope.fanout_deadline(), start + Duration::from_millis(700));
    tokio::time::advance(Duration::from_millis(400)).await;
    assert_eq!(
        scope.fanout_deadline(),
        start + Duration::from_millis(900),
        "a tenth of the budget is held back to assemble the response"
    );
}

#[tokio::test(start_paused = true)]
async fn a_fanout_that_starts_once_the_budget_is_spent_waits_half_of_what_is_left() {
    let scope = scope(RequestAsks::default());
    let start = tokio::time::Instant::now();
    let fanout_end = start + Duration::from_millis(119_500);
    assert_eq!(scope.fanout_deadline(), fanout_end);
    tokio::time::advance(Duration::from_millis(119_000)).await;
    assert_eq!(
        scope.fanout_deadline(),
        fanout_end,
        "the reserve is still whole"
    );
    // A shard that hung held its fan-out to the end of the budget. Each
    // step after it leaves half of what is left to the steps after itself.
    tokio::time::advance(Duration::from_millis(500)).await;
    assert_eq!(
        scope.fanout_deadline(),
        start + Duration::from_millis(119_750)
    );
    tokio::time::advance(Duration::from_millis(250)).await;
    assert_eq!(
        scope.fanout_deadline(),
        start + Duration::from_millis(119_875)
    );
    assert!(scope.fanout_deadline() < scope.query_deadline());
}
