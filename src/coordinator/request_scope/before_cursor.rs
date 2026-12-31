//! A page whose deeper search found rows before its cursor: its issue, and
//! what the request knew when the page was cut, kept while the request is
//! searched once more for the rows the page lacks.

use std::time::Duration;

use tokio::time::Instant;

use super::{RequestScope, ScopeState};
use crate::pb::{QueryIssue, QueryIssueReason, QueryStage};

/// What a request had recorded when a run of it ended: the shards that
/// answered, its issues and what it holds of them.
pub(crate) struct RunKept(Box<ScopeState>);

impl RequestScope {
    /// Record that this page's search holds `rows` more rows before the
    /// cursor's boundary than the search that minted the cursor did: as a
    /// rule rows that no page of the list held. The count is the difference
    /// of two ranks, so a row that one search lost and a later one found
    /// again counts too. The page itself is whole, so this names no shard,
    /// loses none and refuses no request.
    pub(crate) fn rows_before_cursor(&self, stage: QueryStage, rows: u32) {
        self.state().issues.push(QueryIssue {
            reason: QueryIssueReason::RowsBeforeCursor as i32,
            stage: stage as i32,
            shard: None,
            target: String::new(),
            detail: format!(
                "this page's search went deeper than the search of the page before it and \
                 holds {rows} more row(s) before the cursor: as a rule rows that are on no \
                 page of this list"
            ),
            rows_retained: 0,
        });
    }

    /// What the run that just ended recorded, to stand on again when the
    /// run after it gives no answer.
    pub(crate) fn keep_run(&self) -> RunKept {
        RunKept(Box::new(self.state().clone()))
    }

    /// Take the request back to `kept`: what a later run recorded goes, as
    /// its rows did.
    pub(crate) fn stand_on(&self, kept: RunKept) {
        *self.state() = *kept.0;
    }

    /// Whether the request has twice `run` left of its time: room for a
    /// run as long as the one that took `run`, and as much again in hand.
    pub(crate) fn has_time_for(&self, run: Duration) -> bool {
        let left = self
            .query_deadline
            .saturating_duration_since(Instant::now());
        left >= run.saturating_mul(2)
    }
}

impl crate::coordinator::CoordinatorServiceImpl {
    /// Report that the page being served found `rows` rows before its
    /// cursor (`QueryResponse.rows_before_cursor`).
    pub(crate) fn rows_before_cursor(&self, stage: QueryStage, rows: u32) {
        if let Some(scope) = &self.request_scope {
            scope.rows_before_cursor(stage, rows);
        }
    }

    /// [`RequestScope::keep_run`], inside a request.
    pub(crate) fn keep_run(&self) -> Option<RunKept> {
        self.request_scope.as_ref().map(|scope| scope.keep_run())
    }

    /// [`RequestScope::stand_on`].
    pub(crate) fn stand_on(&self, kept: Option<RunKept>) {
        if let (Some(scope), Some(kept)) = (&self.request_scope, kept) {
            scope.stand_on(kept);
        }
    }

    /// Whether a run as long as `run` may follow: [`RequestScope::has_time_for`].
    /// Outside a request nothing limits it.
    pub(crate) fn has_time_for(&self, run: Duration) -> bool {
        self.request_scope
            .as_ref()
            .is_none_or(|scope| scope.has_time_for(run))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::coordinator::health_ledger::HealthLedger;
    use crate::coordinator::request_policy::{RequestAsks, RequestPolicy};
    use crate::coordinator::FanoutLimits;
    use crate::pb::QueryStatus;

    /// A request that takes no partial answer hears of rows before its
    /// cursor as a warning. It names no shard, so none is lost and a route
    /// that needs every shard is served. A run that is dropped or started
    /// over forgets it: the next run cuts its own page.
    #[test]
    fn rows_before_the_cursor_warn_and_refuse_nothing() {
        let asks = RequestAsks {
            allow_partial_results: Some(false),
            ..Default::default()
        };
        let policy = RequestPolicy::resolve(asks, FanoutLimits::default(), true, None).unwrap();
        let shards = vec!["http://shard-a".into(), "http://shard-b".into()];
        let scope = RequestScope::new(policy, shards, Arc::new(HealthLedger::default()));
        scope.every_shard_answered(None);
        assert_eq!(scope.outcome().status, QueryStatus::Success);
        scope.rows_before_cursor(QueryStage::Dense, 2);
        let outcome = scope.outcome();
        assert_eq!(outcome.status, QueryStatus::Warn);
        let [issue] = &outcome.issues[..] else {
            panic!("one issue: {:?}", outcome.issues);
        };
        let named = (issue.reason(), issue.shard, issue.stage());
        let before = QueryIssueReason::RowsBeforeCursor;
        assert_eq!(named, (before, None, QueryStage::Dense));
        assert!(issue.detail.contains("holds 2 more row(s)"), "{issue:?}");
        assert!(!crate::query_status::is_shard_loss(issue));
        let coverage = outcome.coverage;
        assert_eq!((coverage.shards_complete, coverage.shards_missing), (2, 0));
        assert!(scope.whole() && !scope.any_lost());
        scope.require_every_shard("an exact count").unwrap();
        assert_eq!(scope.started_over(&[]).outcome().issues, []);
        scope.forget_dropped_run();
        assert_eq!(scope.outcome().issues, []);
    }

    fn scope_of_two() -> RequestScope {
        let policy =
            RequestPolicy::resolve(RequestAsks::default(), FanoutLimits::default(), true, None);
        let shards = vec!["http://shard-a".into(), "http://shard-b".into()];
        RequestScope::new(policy.unwrap(), shards, Arc::new(HealthLedger::default()))
    }

    /// The page in hand stands again as it was cut when the run after it
    /// lost a shard: every shard behind it, its one warning, nothing of the
    /// later run.
    #[test]
    fn a_kept_run_stands_again_after_a_later_run_failed() {
        let scope = scope_of_two();
        scope.every_shard_answered(None);
        scope.rows_before_cursor(QueryStage::Dense, 1);
        let kept = scope.keep_run();
        let cut = scope.outcome();
        scope.forget_dropped_run();
        scope.lose(crate::coordinator::request_scope::ShardLoss {
            shard: 1,
            stage: QueryStage::Dense,
            target: "http://shard-b",
            error: &tonic::Status::unavailable("gone"),
            rows: 0,
            retained: Vec::new(),
            elapsed: Duration::ZERO,
        });
        assert!(scope.any_lost());
        assert_ne!(scope.outcome().issues, cut.issues);
        scope.stand_on(kept);
        let stands = scope.outcome();
        assert_eq!(stands.status, QueryStatus::Warn);
        assert_eq!(stands.issues, cut.issues);
        let coverage = stands.coverage;
        assert_eq!((coverage.shards_complete, coverage.shards_missing), (2, 0));
        assert!(scope.whole() && !scope.any_lost());
    }

    /// A request is searched again only while twice the time of the run
    /// before is left of it.
    #[tokio::test(start_paused = true)]
    async fn a_run_may_follow_while_twice_its_time_is_left() {
        let scope = scope_of_two();
        let budget = scope.budget();
        assert!(scope.has_time_for(budget / 2));
        assert!(!scope.has_time_for(budget / 2 + Duration::from_millis(1)));
        tokio::time::advance(budget / 2).await;
        assert!(scope.has_time_for(budget / 4));
        assert!(!scope.has_time_for(budget / 4 + Duration::from_millis(1)));
        tokio::time::advance(budget).await;
        assert!(scope.has_time_for(Duration::ZERO));
        assert!(!scope.has_time_for(Duration::from_millis(1)));
    }
}
