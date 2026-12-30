//! The nodes below a relay that a request already goes on without.

use super::{Coverage, RequestScope, ScopeState};
use crate::coordinator::CoordinatorServiceImpl;
use crate::pb::{QueryIssue, QueryIssueReason, QueryStage};
use crate::query_status::is_shard_loss;

impl ScopeState {
    /// The addresses of the nodes the relay `shard` said it answered
    /// without. One whose rows the answer kept is not among them: those rows
    /// still need it.
    pub(super) fn left_out(&self, shard: usize) -> Vec<String> {
        let lost = || self.relayed[shard].iter().filter(|i| is_shard_loss(i));
        let kept: Vec<&str> = lost()
            .filter(|issue| issue.rows_retained > 0)
            .map(|issue| issue.target.as_str())
            .collect();
        let mut out: Vec<String> = Vec::new();
        for issue in lost() {
            let target = issue.target.as_str();
            let named = out.iter().any(|known| known == target);
            if !target.is_empty() && !named && !kept.contains(&target) {
                out.push(target.to_string());
            }
        }
        out
    }
}

impl RequestScope {
    /// A fan-out of this request asks fewer shards than there are, by its filter.
    pub(crate) fn rules_shards_out(&self) {
        self.state().ruled_shards_out = true;
    }

    pub(crate) fn ruled_shards_out(&self) -> bool {
        self.state().ruled_shards_out
    }

    /// Count the shards at `targets` as missing from the start: the caller
    /// of this relay already goes on without them. Their health is not
    /// marked, since nothing was asked of them.
    fn leave_out(&self, targets: &[String]) {
        let mut state = self.state();
        state.told_left_out = targets.to_vec();
        for (shard, primary) in self.primaries.iter().enumerate() {
            if !targets.contains(primary) {
                continue;
            }
            state.shards[shard] = Coverage::Missing;
            state.lost_targets.insert(primary.clone());
            state.issues.push(QueryIssue {
                reason: QueryIssueReason::ShardUnavailable as i32,
                stage: QueryStage::Admission as i32,
                shard: Some(shard as u32),
                target: primary.clone(),
                detail: "left out: the request already goes on without it".to_string(),
                rows_retained: 0,
            });
        }
    }
}

impl CoordinatorServiceImpl {
    /// What this request tells the relay `shard` it already goes on without:
    /// the nodes below it that an earlier scan of the request lost. Lost
    /// once, a node stays out for the rest of the request, as a shard asked
    /// directly does. Empty for a node, and outside a query that pinned its
    /// read versions, since a relay needs one to stand for what it leaves
    /// out. A relay's own scan has none pinned: it hands on what its caller
    /// named, whichever child that lies below.
    pub(crate) fn left_out(&self, shard: usize) -> Vec<String> {
        match (&self.request_scope, &self.query_read_versions) {
            (Some(scope), Some(_)) => scope.state().left_out(shard),
            (Some(scope), None) => scope.state().told_left_out.clone(),
            _ => Vec::new(),
        }
    }

    /// This relay scan without the children at `targets`.
    pub(crate) fn leaving_out(self, targets: &[String]) -> Self {
        if let Some(scope) = &self.request_scope {
            scope.leave_out(targets);
        }
        self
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

    fn scope() -> RequestScope {
        let limits = FanoutLimits::default();
        let policy = RequestPolicy::resolve(RequestAsks::default(), limits, true, None).unwrap();
        let shards = vec!["http://a".to_string(), "http://b".to_string()];
        RequestScope::new(policy, shards, Arc::new(HealthLedger::default()))
    }

    fn issue(reason: QueryIssueReason, target: &str, rows_retained: u64) -> QueryIssue {
        QueryIssue {
            reason: reason as i32,
            stage: QueryStage::Dense as i32,
            shard: Some(1),
            target: target.to_string(),
            detail: "gone".to_string(),
            rows_retained,
        }
    }

    fn report(scope: &RequestScope, issues: Vec<QueryIssue>) {
        let warn = QueryStatus::Warn as i32;
        scope.below(0, warn, None, issues).unwrap();
    }

    #[test]
    fn only_a_node_lost_without_kept_rows_is_left_out_and_each_is_named_once() {
        let scope = scope();
        let lost = QueryIssueReason::ShardUnavailable;
        report(
            &scope,
            vec![
                issue(lost, "http://gone", 0),
                issue(QueryIssueReason::ShardTimeout, "http://slow", 0),
                issue(QueryIssueReason::ReplicaFailover, "http://covered", 0),
                issue(lost, "http://kept", 3),
                issue(lost, "http://kept", 0),
                issue(lost, "", 0),
            ],
        );
        assert_eq!(scope.state().left_out(0), ["http://gone", "http://slow"]);
        assert!(scope.state().left_out(1).is_empty());

        // A second scan reports the node it was told to leave out, and one
        // more: only the new one is news.
        report(
            &scope,
            vec![issue(lost, "http://gone", 0), issue(lost, "http://next", 0)],
        );
        assert_eq!(
            scope.state().left_out(0),
            ["http://gone", "http://slow", "http://next"]
        );
        let outcome = scope.outcome();
        let gone = |issue: &&QueryIssue| issue.target == "http://gone";
        assert_eq!(outcome.issues.iter().filter(gone).count(), 1);
    }

    #[test]
    fn a_relay_counts_the_shards_its_caller_left_out_as_missing() {
        let scope = scope();
        scope.leave_out(&["http://b".to_string(), "http://below-a".to_string()]);
        assert!(!scope.is_lost(0));
        assert!(scope.is_lost(1));
        let outcome = scope.outcome();
        assert_eq!(outcome.issues.len(), 1, "{:?}", outcome.issues);
        assert_eq!(outcome.issues[0].target, "http://b");
        assert_eq!(outcome.coverage.shards_missing, 1);
    }
}
