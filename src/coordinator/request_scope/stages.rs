//! What a request records about its optional stages.

use super::RequestScope;
use crate::pb::{QueryIssue, QueryIssueReason, QueryStage};
use crate::query_status::may_degrade;

impl RequestScope {
    /// Record that an optional stage did not run, or left rows as the stage
    /// before it ranked them. Returns false when the query must fail
    /// instead: the reason is not one an answer may stand on, or the
    /// request refuses a partial answer. Rows a stage had no input for are
    /// all still in the answer, so that reason is recorded either way.
    pub(crate) fn stage_fell_back(
        &self,
        reason: QueryIssueReason,
        stage: QueryStage,
        detail: String,
    ) -> bool {
        let always = reason == QueryIssueReason::MissingCandidate;
        if !may_degrade(reason) || !(always || self.policy.allow_partial) {
            return false;
        }
        self.state().issues.push(QueryIssue {
            reason: reason as i32,
            stage: stage as i32,
            shard: None,
            target: String::new(),
            detail,
            rows_retained: 0,
        });
        true
    }

    /// Forget what a run recorded about its own rows, when those rows are
    /// dropped and the route runs again: the issues of its optional stages,
    /// and the hold a stage put on the shards once the rows were merged. A
    /// route that needs every shard says so again when it starts. What the
    /// run found out about the shards stands: a shard it went on without
    /// is not asked again.
    pub(crate) fn forget_dropped_run(&self) {
        let mut state = self.state();
        state.issues.retain(|issue| issue.shard.is_some());
        state.shards_held = false;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tonic::Status;

    use super::*;
    use crate::coordinator::health_ledger::HealthLedger;
    use crate::coordinator::request_policy::{RequestAsks, RequestPolicy};
    use crate::coordinator::request_scope::ShardLoss;
    use crate::coordinator::FanoutLimits;
    use crate::pb::QueryStatus;

    fn scope(asks: RequestAsks) -> RequestScope {
        let policy = RequestPolicy::resolve(asks, FanoutLimits::default(), true, None).unwrap();
        let shards = vec!["http://shard-a".into(), "http://shard-b".into()];
        RequestScope::new(policy, shards, Arc::new(HealthLedger::default()))
    }

    fn strict() -> RequestAsks {
        RequestAsks {
            allow_partial_results: Some(false),
            ..Default::default()
        }
    }

    #[test]
    fn a_stage_falls_back_only_for_a_degradable_reason_the_request_accepts() {
        let lenient = scope(RequestAsks::default());
        let detail = || "reranker".to_string();
        assert!(lenient.stage_fell_back(
            QueryIssueReason::StageTimeout,
            QueryStage::Rerank,
            detail()
        ));
        assert!(!lenient.stage_fell_back(
            QueryIssueReason::IntegrityError,
            QueryStage::Rerank,
            detail()
        ));
        let outcome = lenient.outcome();
        assert_eq!(outcome.status, QueryStatus::Warn);
        assert!(outcome.coverage.timed_out);
        assert_eq!(
            outcome.issues,
            vec![QueryIssue {
                reason: QueryIssueReason::StageTimeout as i32,
                stage: QueryStage::Rerank as i32,
                shard: None,
                target: String::new(),
                detail: detail(),
                rows_retained: 0,
            }]
        );
        let strict = scope(strict());
        assert!(!strict.stage_fell_back(
            QueryIssueReason::StageUnavailable,
            QueryStage::Rerank,
            detail()
        ));
        assert!(strict.stage_fell_back(
            QueryIssueReason::MissingCandidate,
            QueryStage::Rerank,
            detail()
        ));
        assert_eq!(strict.outcome().status, QueryStatus::Warn);
        assert!(!strict.outcome().coverage.timed_out);
    }

    #[test]
    fn a_dropped_run_takes_its_stage_issues_and_its_hold_with_it_and_leaves_the_shards_it_lost() {
        let scope = scope(RequestAsks::default());
        let slow = Status::deadline_exceeded("slow");
        scope.lose(ShardLoss {
            shard: 1,
            stage: QueryStage::Lexical,
            error: &slow,
            target: "http://shard-b",
            rows: 0,
            retained: Vec::new(),
            elapsed: std::time::Duration::from_millis(40),
        });
        let detail = || "reranker".to_string();
        assert!(scope.stage_fell_back(
            QueryIssueReason::StageTimeout,
            QueryStage::Rerank,
            detail()
        ));
        assert!(scope.stage_fell_back(
            QueryIssueReason::MissingCandidate,
            QueryStage::Rerank,
            detail()
        ));
        assert_eq!(scope.outcome().issues.len(), 3);

        scope.hold_shards();
        assert!(!scope.allows_partial());
        scope.forget_dropped_run();
        assert!(
            scope.allows_partial(),
            "the rows the hold stood for are gone"
        );
        let outcome = scope.outcome();
        assert_eq!(outcome.status, QueryStatus::Warn);
        assert_eq!(outcome.issues.len(), 1);
        assert_eq!(outcome.issues[0].shard, Some(1));
        assert!(outcome.coverage.timed_out, "the shard's timeout stands");

        let no_loss = self::scope(RequestAsks::default());
        assert!(no_loss.stage_fell_back(
            QueryIssueReason::StageTimeout,
            QueryStage::Rerank,
            detail()
        ));
        no_loss.forget_dropped_run();
        let outcome = no_loss.outcome();
        assert_eq!(outcome.status, QueryStatus::Success);
        assert!(!outcome.coverage.timed_out);
    }
}
