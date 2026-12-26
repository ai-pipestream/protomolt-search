//! What a request makes of shards that are bringing back rows.

use std::sync::Arc;
use std::time::Duration;

use tonic::{Code, Status};

use super::*;
use crate::coordinator::health_ledger::HealthLedger;
use crate::coordinator::request_policy::{RequestAsks, RequestPolicy};
use crate::coordinator::request_scope::{ShardAnswer, ShardLoss};
use crate::coordinator::FanoutLimits;
use crate::pb::QueryStatus;

const A: &str = "http://shard-a";
const B: &str = "http://shard-b";

fn scope(partial: bool) -> RequestScope {
    let asks = RequestAsks {
        allow_partial_results: Some(partial),
        include_shard_stats: true,
        ..Default::default()
    };
    let policy = RequestPolicy::resolve(asks, FanoutLimits::default(), true, None).unwrap();
    let shards = vec![A.into(), B.into()];
    RequestScope::new(policy, shards, Arc::new(HealthLedger::default()))
}

fn told(rows: u64, shards: u32) -> RowsComingBack {
    RowsComingBack { rows, shards }
}

fn answered(scope: &RequestScope, shard: usize) {
    scope.answered(ShardAnswer {
        shard,
        stage: QueryStage::Dense,
        target: [A, B][shard],
        rows: 5,
        elapsed: Duration::from_millis(40),
    });
}

/// Planned, complete, partial and missing shards.
fn counts(scope: &RequestScope) -> [u32; 4] {
    let c = scope.outcome().coverage;
    [
        c.shards_planned,
        c.shards_complete,
        c.shards_partial,
        c.shards_missing,
    ]
}

/// The WARN a relay sends for `leaves` shards below it, one of which lacks
/// `rows`.
fn relayed(leaves: u32, rows: u64) -> (i32, Option<QueryCoverage>, Vec<QueryIssue>) {
    let child = ComingBack {
        told: told(rows, 1),
        target: "http://child".into(),
    };
    let coverage = QueryCoverage {
        shards_planned: leaves,
        shards_complete: leaves - 1,
        shards_partial: 1,
        ..Default::default()
    };
    (
        QueryStatus::Warn as i32,
        Some(coverage),
        vec![child.issue(0)],
    )
}

#[test]
fn a_shard_that_lacks_rows_is_partial_and_named_once() {
    let scope = scope(true);
    scope.rows_coming_back(1, B, told(3, 1)).unwrap();
    answered(&scope, 0);
    answered(&scope, 1);
    // Asked again when some of its rows were back.
    scope.rows_coming_back(1, B, told(1, 1)).unwrap();
    scope.require_an_answer().unwrap();
    assert!(!scope.any_lost() && !scope.whole());
    assert_eq!(counts(&scope), [2, 1, 1, 0]);
    let outcome = scope.outcome();
    assert_eq!(outcome.status, QueryStatus::Warn);
    let expected = QueryIssue {
        reason: REASON,
        stage: QueryStage::Unspecified as i32,
        shard: Some(1),
        target: B.into(),
        detail: told(3, 1).detail(),
        rows_retained: 0,
    };
    assert_eq!(outcome.issues, [expected]);
    let statuses: Vec<i32> = outcome.shard_stats.iter().map(|s| s.status).collect();
    let (whole, short) = (QueryStatus::Success as i32, QueryStatus::Warn as i32);
    assert_eq!(statuses, [whole, short]);
}

#[test]
fn a_request_that_takes_no_partial_answer_is_refused_by_shard() {
    let scope = scope(false);
    let refusal = scope.rows_coming_back(1, B, told(3, 1)).unwrap_err();
    assert_eq!(refusal.code(), Code::Unavailable);
    let message = refusal.message();
    assert!(message.contains("shard 1 (http://shard-b)"), "{message}");
    assert!(message.contains("3 rows"), "{message}");
}

#[test]
fn a_route_that_needs_every_row_fails_whenever_it_learns_of_one_missing() {
    let before = scope(true);
    before.require_every_shard("browse").unwrap();
    let refusal = before.rows_coming_back(0, A, told(3, 1)).unwrap_err();
    assert_eq!(refusal.code(), Code::Unavailable);

    let after = scope(true);
    after.rows_coming_back(0, A, told(3, 1)).unwrap();
    let refusal = after.require_every_shard("browse").unwrap_err();
    assert_eq!(refusal.code(), Code::Unavailable);
    let message = refusal.message();
    assert!(message.contains("shard 0 does not hold all"), "{message}");

    // Another route may run once this one's work is dropped.
    before.forget_dropped_run();
    before.rows_coming_back(0, A, told(3, 1)).unwrap();
}

/// Once the rows are merged no shard may be left out, but one that was short
/// before is still served from.
#[test]
fn a_stage_after_the_merge_goes_on_without_the_rows() {
    let scope = scope(true);
    scope.hold_shards();
    scope.rows_coming_back(1, B, told(3, 1)).unwrap();
    let (status, coverage, issues) = relayed(2, 4);
    scope.below(0, status, coverage, issues).unwrap();
    let away = Status::unavailable("refused");
    assert!(!scope.may_lose(&away));
}

#[test]
fn a_dropped_run_leaves_what_a_shard_said_of_its_rows() {
    let scope = scope(true);
    scope.rows_coming_back(1, B, told(3, 1)).unwrap();
    scope.forget_dropped_run();
    assert_eq!(scope.outcome().issues.len(), 1);
}

/// A shard that only gave its statistics scored nothing, but the statistics
/// were short, and with them every score.
#[test]
fn a_shard_that_only_gave_statistics_is_partial() {
    let scope = scope(true);
    answered(&scope, 0);
    assert_eq!(counts(&scope), [1, 1, 0, 0]);
    scope.rows_coming_back(1, B, told(3, 1)).unwrap();
    assert_eq!(counts(&scope), [2, 1, 1, 0]);
}

/// A route that counts its shards all at once does not count one that lacks
/// rows as whole.
#[test]
fn a_route_that_heard_from_every_shard_counts_a_short_one_as_partial() {
    let scope = scope(true);
    scope.rows_coming_back(1, B, told(3, 1)).unwrap();
    scope.every_shard_answered(None);
    assert_eq!(counts(&scope), [2, 1, 1, 0]);
}

/// A relay's scan names the child; its other calls only add up what the
/// children said. The answer has the child's issue, and counts it once.
#[test]
fn what_a_relay_says_twice_counts_once() {
    let scope = scope(true);
    scope.rows_coming_back(0, A, told(4, 1)).unwrap();
    let (status, coverage, issues) = relayed(3, 4);
    scope.below(0, status, coverage, issues).unwrap();
    answered(&scope, 0);
    answered(&scope, 1);
    assert_eq!(counts(&scope), [4, 3, 1, 0]);
    let outcome = scope.outcome();
    assert_eq!(outcome.issues.len(), 1, "{:?}", outcome.issues);
    assert_eq!(outcome.issues[0].target, "http://child");
}

/// A relay whose route carries no coverage counts as the shards it last
/// reported, as many of them partial as it says.
#[test]
fn a_relay_without_a_coverage_counts_the_shards_it_speaks_of() {
    let scope = scope(true);
    scope.ledger.leaves_reported(A, 5);
    scope.rows_coming_back(0, A, told(9, 2)).unwrap();
    answered(&scope, 0);
    answered(&scope, 1);
    assert_eq!(counts(&scope), [6, 4, 2, 0]);
    let detail = &scope.outcome().issues[0].detail;
    assert!(detail.contains("2 shards below it"), "{detail}");
}

#[test]
fn a_shard_that_lacked_rows_and_then_failed_is_lost() {
    let scope = scope(true);
    scope.rows_coming_back(1, B, told(3, 1)).unwrap();
    answered(&scope, 0);
    scope.lose(ShardLoss {
        shard: 1,
        stage: QueryStage::Dense,
        target: B,
        error: &Status::deadline_exceeded("slow"),
        rows: 0,
        retained: Vec::new(),
        elapsed: Duration::from_millis(40),
    });
    assert_eq!(counts(&scope), [2, 1, 0, 1]);
    let failed = scope.require_every_shard("browse").unwrap_err();
    assert_eq!(failed.code(), Code::Unavailable);
}

/// When every shard is lost the failure is theirs, not that rows were away.
#[test]
fn a_fleet_that_timed_out_says_so_although_rows_were_away() {
    let scope = scope(true);
    scope.rows_coming_back(1, B, told(3, 1)).unwrap();
    for (shard, target) in [A, B].into_iter().enumerate() {
        scope.lose(ShardLoss {
            shard,
            stage: QueryStage::Dense,
            target,
            error: &Status::deadline_exceeded("slow"),
            rows: 0,
            retained: Vec::new(),
            elapsed: Duration::from_millis(40),
        });
    }
    let failed = scope.require_an_answer().unwrap_err();
    assert_eq!(failed.code(), Code::DeadlineExceeded);
}
