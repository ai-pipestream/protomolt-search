//! The issue of a page whose deeper search found rows before its cursor.

use super::RequestScope;
use crate::pb::{QueryIssue, QueryIssueReason, QueryStage};

impl RequestScope {
    /// Record that this page's search holds `rows` more rows before the
    /// cursor's boundary than the search that minted the cursor did. No
    /// page of the list holds them. The page itself is whole, so this names
    /// no shard, loses none and refuses no request.
    pub(crate) fn rows_before_cursor(&self, stage: QueryStage, rows: u32) {
        self.state().issues.push(QueryIssue {
            reason: QueryIssueReason::RowsBeforeCursor as i32,
            stage: stage as i32,
            shard: None,
            target: String::new(),
            detail: format!(
                "this page's search went deeper than the search of the page before it and \
                 found {rows} more row(s) that rank before the cursor: they are on no page of \
                 this list"
            ),
            rows_retained: 0,
        });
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
        assert!(issue.detail.contains("found 2 more row(s)"), "{issue:?}");
        assert!(!crate::query_status::is_shard_loss(issue));
        let coverage = outcome.coverage;
        assert_eq!((coverage.shards_complete, coverage.shards_missing), (2, 0));
        assert!(scope.whole() && !scope.any_lost());
        scope.require_every_shard("an exact count").unwrap();
        assert_eq!(scope.started_over(&[]).outcome().issues, []);
        scope.forget_dropped_run();
        assert_eq!(scope.outcome().issues, []);
    }
}
