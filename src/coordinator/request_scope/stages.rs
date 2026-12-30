//! What a request records about its optional stages.

use super::{Coverage, RequestScope};
use crate::pb::{QueryIssue, QueryIssueReason, QueryStage, QueryStatus};
use crate::query_status::{is_shard_loss, may_degrade};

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
    /// is not asked again, and is missing from the answer, since the rows
    /// kept from it went with the run. The same goes for a node below a
    /// relay that the relay went on without. What the shards still asked
    /// reported (that they answered, their statistics, a replica that answered
    /// for its primary, and a relay's coverage) goes too: the next run asks them again. A
    /// replica that stood in at admission stays told: the request reads that
    /// copy in every run. So does that the search started over. That a shard
    /// lacks rows stays too: what this run read of it may outlive the run.
    pub(crate) fn forget_dropped_run(&self) {
        let mut state = self.state();
        let state = &mut *state;
        state.shards_held = false;
        state.every_row_needed = false;
        state.lexical_basis = None;
        state.copies.forget_run();
        #[cfg(feature = "net")]
        state.behind_backend.fill(false);
        state.retained.clear();
        for issue in &mut state.issues {
            issue.rows_retained = 0;
        }
        let mut lost = Vec::with_capacity(state.shards.len());
        for coverage in &mut state.shards {
            *coverage = match *coverage {
                Coverage::Partial => Coverage::Missing,
                // Its rows went with the run.
                Coverage::Complete => Coverage::Unplanned,
                stands => stands,
            };
            lost.push(*coverage == Coverage::Missing);
        }
        let admission = QueryStage::Admission as i32;
        state.issues.retain(|issue| {
            let started_over = issue.reason() == QueryIssueReason::StartedOver;
            let stands =
                |shard: u32| lost[shard as usize] || issue.stage == admission || started_over;
            issue.shard.is_some_and(stands)
        });
        // Two calls of the run may have lost the same shard.
        let mut told = std::collections::HashSet::new();
        state.issues.retain(|issue| {
            !is_shard_loss(issue) || told.insert((issue.shard, issue.target.clone()))
        });
        state.stats.retain(|stats| lost[stats.shard as usize]);
        for stats in &mut state.stats {
            stats.status = QueryStatus::Failed as i32;
        }
        state.below.fill(None);
        for (relayed, timed_out) in state.relayed.iter_mut().zip(&mut state.relay_timed_out) {
            relayed.retain(|issue| is_shard_loss(issue) && !issue.target.is_empty());
            relayed.iter_mut().for_each(|issue| issue.rows_retained = 0);
            // A node whose rows were kept is told again by the next call that lost it.
            relayed.retain(|issue| told.insert((None, issue.target.clone())));
            let timeout = QueryIssueReason::ShardTimeout as i32;
            *timed_out = relayed.iter().any(|issue| issue.reason == timeout);
        }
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

    /// The next run asks a shard that is still in the request again, and
    /// says itself whether a replica answered. Admission is not run again and
    /// a lost shard is not asked, so what was said of either stands.
    #[test]
    fn a_failover_goes_with_the_dropped_run_unless_the_shard_was_lost() {
        let scope = scope(RequestAsks::default());
        let away = Status::unavailable("away");
        scope.failover(0, QueryStage::Admission, &away);
        for shard in [0, 1] {
            scope.failover(shard, QueryStage::Dense, &away);
        }
        scope.lose(ShardLoss {
            shard: 1,
            stage: QueryStage::Rerank,
            error: &away,
            target: "http://shard-b",
            rows: 0,
            retained: Vec::new(),
            elapsed: std::time::Duration::from_millis(40),
        });
        scope.forget_dropped_run();
        scope.failover(0, QueryStage::Dense, &away);
        let issues = scope.outcome().issues;
        let told = issues.iter().map(|one| (one.shard, one.stage, one.reason));
        let (admission, dense) = (QueryStage::Admission as i32, QueryStage::Dense as i32);
        let failover = QueryIssueReason::ReplicaFailover as i32;
        let lost = QueryIssueReason::ShardUnavailable as i32;
        assert_eq!(
            told.collect::<Vec<_>>(),
            [
                (Some(0), admission, failover),
                (Some(0), dense, failover),
                (Some(1), dense, failover),
                (Some(1), QueryStage::Rerank as i32, lost),
            ]
        );
    }

    /// A primary that is back when the next run asks it answers for itself:
    /// nothing in the answer came from the replica.
    #[test]
    fn a_failover_of_a_dropped_run_is_not_told_when_the_next_run_needs_none() {
        let scope = scope(RequestAsks::default());
        scope.failover(0, QueryStage::Dense, &Status::unavailable("away"));
        scope.forget_dropped_run();
        assert!(scope.outcome().issues.is_empty());
    }

    const RELAY: &str = "http://shard-a";

    /// The relay on shard 0 reports that a shard below it timed out.
    fn relay_reports_a_child_timeout(scope: &RequestScope) {
        let below = crate::pb::QueryCoverage {
            shards_planned: 2,
            shards_complete: 1,
            shards_partial: 0,
            shards_missing: 1,
            timed_out: true,
        };
        let child = QueryIssue {
            reason: QueryIssueReason::ShardTimeout as i32,
            stage: QueryStage::Dense as i32,
            shard: Some(1),
            target: "http://child-1".into(),
            detail: "child 1 timed out".into(),
            rows_retained: 0,
        };
        let warn = QueryStatus::Warn as i32;
        scope.below(0, warn, Some(below), vec![child]).unwrap();
    }

    /// One run: shard 0 is a relay that answers without a shard below it
    /// that timed out, and shard 1 times out after sending 2 rows the
    /// answer keeps.
    fn run_with_relay_and_kept_rows(scope: &RequestScope, first: bool) {
        relay_reports_a_child_timeout(scope);
        scope.answered(super::super::ShardAnswer {
            shard: 0,
            stage: QueryStage::Dense,
            target: RELAY,
            rows: 5,
            elapsed: std::time::Duration::from_millis(40),
        });
        if !first {
            return;
        }
        let kept = |id| super::super::KeptRow { id, identity: None };
        scope.lose(ShardLoss {
            shard: 1,
            stage: QueryStage::Dense,
            error: &Status::deadline_exceeded("slow"),
            target: "http://shard-b",
            rows: 2,
            retained: vec![kept(7), kept(8)],
            elapsed: std::time::Duration::from_millis(40),
        });
    }

    #[test]
    fn a_dropped_run_takes_its_kept_rows_and_statistics_with_it() {
        let scope = scope(RequestAsks {
            include_shard_stats: true,
            ..Default::default()
        });
        run_with_relay_and_kept_rows(&scope, true);
        assert_eq!(scope.outcome().coverage.shards_partial, 1);
        assert!(scope.refuse_retained(&[7], "rerank").is_err());

        scope.forget_dropped_run();
        let outcome = scope.outcome();
        assert_eq!(outcome.issues.len(), 2, "{:?}", outcome.issues);
        assert_eq!(
            (outcome.issues[1].shard, outcome.issues[1].rows_retained),
            (Some(1), 0),
            "the lost shard's kept rows went with the run"
        );
        assert_eq!(
            (
                outcome.coverage.shards_partial,
                outcome.coverage.shards_missing
            ),
            (0, 1)
        );
        assert!(outcome.coverage.timed_out, "shard 1's timeout stands");
        assert!(scope.refuse_retained(&[7, 8], "rerank").is_ok());
        assert_eq!(outcome.shard_stats.len(), 1);
        assert_eq!(
            (outcome.shard_stats[0].shard, outcome.shard_stats[0].status),
            (1, QueryStatus::Failed as i32)
        );
        assert!(
            scope.is_lost(1),
            "a shard the run went on without stays out"
        );

        // The next run asks the relay again, without the node it lost; what it
        // says of that node is counted once.
        run_with_relay_and_kept_rows(&scope, false);
        let outcome = scope.outcome();
        let shards: Vec<_> = outcome.issues.iter().map(|issue| issue.shard).collect();
        assert_eq!(shards, vec![Some(0), Some(1)]);
        let stats: Vec<_> = outcome.shard_stats.iter().map(|s| s.shard).collect();
        assert_eq!(stats, vec![0, 1]);
        assert_eq!(outcome.coverage.shards_planned, 3);
        assert_eq!(outcome.coverage.shards_missing, 2);
    }

    /// The node a relay went on without stays out of the next run, so the
    /// timeout reported for it stays explained, whether the relay is asked
    /// again or was lost itself.
    #[test]
    fn a_node_lost_below_a_relay_stays_out_after_the_run_is_dropped() {
        let asked_again = scope(RequestAsks::default());
        relay_reports_a_child_timeout(&asked_again);
        asked_again.forget_dropped_run();
        let outcome = asked_again.outcome();
        assert!(outcome.coverage.timed_out);
        assert_eq!(outcome.issues.len(), 1, "{:?}", outcome.issues);
        assert_eq!(asked_again.state().left_out(0), ["http://child-1"]);
        assert!(asked_again.state().left_out(1).is_empty());

        let lost = scope(RequestAsks::default());
        relay_reports_a_child_timeout(&lost);
        lost.lose(ShardLoss {
            shard: 0,
            stage: QueryStage::Lexical,
            error: &Status::unavailable("relay away"),
            target: RELAY,
            rows: 0,
            retained: Vec::new(),
            elapsed: std::time::Duration::from_millis(40),
        });
        lost.forget_dropped_run();
        let outcome = lost.outcome();
        assert!(
            outcome.coverage.timed_out,
            "the lost relay's timeout stands"
        );
        let reasons: Vec<_> = outcome.issues.iter().map(|issue| issue.reason).collect();
        let timeout = QueryIssueReason::ShardTimeout as i32;
        let unavailable = QueryIssueReason::ShardUnavailable as i32;
        assert!(reasons.contains(&timeout), "{reasons:?}");
        assert!(reasons.contains(&unavailable), "{reasons:?}");
    }
}
