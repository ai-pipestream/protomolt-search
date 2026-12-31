//! Issues about what a shard's answer may lack: a beam that was full, rows
//! dropped after they had raised the floor, a wider walk that was skipped.

use super::RequestScope;
use crate::pb::{QueryIssue, QueryIssueReason, QueryStage, StreamWidening};

impl RequestScope {
    /// Record that the answer dropped a lost shard's primary rows that had
    /// already raised a floor: the answer may be short.
    pub(crate) fn pruned_by_dropped_rows(&self, shard: usize, stage: QueryStage) {
        self.state().issues.push(QueryIssue {
            reason: QueryIssueReason::PrunedByDroppedRows as i32,
            stage: stage as i32,
            shard: Some(shard as u32),
            target: self.primaries[shard].clone(),
            detail: "the rows of the shard's failed copy, dropped for its other copy's, had already raised the \
                     floor that pruned the other shards: the answer may hold fewer rows than \
                     asked"
                .into(),
            rows_retained: 0,
        });
    }

    /// Record that a shard returned all `rows` of its beam of `beam`, and
    /// that its lowest row still made the answer: the shard may hold more
    /// of the answer than its reply carried.
    pub(crate) fn beam_full(&self, shard: usize, stage: QueryStage, beam: u32, rows: usize) {
        self.state().issues.push(QueryIssue {
            reason: QueryIssueReason::ShardBeamFull as i32,
            stage: stage as i32,
            shard: Some(shard as u32),
            target: self.primaries[shard].clone(),
            detail: format!(
                "the shard returned all {rows} rows of its beam of {beam}, and its lowest row made \
                 the answer: rows of the answer past its beam may be missing"
            ),
            rows_retained: 0,
        });
    }

    /// Record that `shard`, or shards below it when it is a relay, paused a
    /// walk that had not settled and could not go on with a wider one: the
    /// answer may hold fewer of the best rows than it does when every shard
    /// goes on. The shard's first walk is whole and in the answer, so this
    /// names no shard as lost and refuses no request.
    pub(crate) fn widening_skipped(
        &self,
        shard: usize,
        stage: QueryStage,
        widening: &StreamWidening,
    ) {
        self.state().issues.push(QueryIssue {
            reason: QueryIssueReason::WideningSkipped as i32,
            stage: stage as i32,
            shard: Some(shard as u32),
            target: self.primaries[shard].clone(),
            detail: format!(
                "a graph walk had not settled and could not go on with a wider one, on {} \
                 shard(s) at this target ({} whose wait ended, {} that failed or could not be \
                 told): their rows are those of the first walk, and better rows may be missing",
                widening.skipped(),
                widening.skipped_wait_ended,
                widening.skipped_failed
            ),
            rows_retained: 0,
        });
    }
}

impl crate::coordinator::CoordinatorServiceImpl {
    /// Report that a shard's answer says it skipped a wider walk
    /// (`StreamWidening::skipped`).
    pub(in crate::coordinator) fn shard_skipped_widening(
        &self,
        shard: usize,
        stage: QueryStage,
        widening: &StreamWidening,
    ) {
        if let Some(scope) = &self.request_scope {
            scope.widening_skipped(shard, stage, widening);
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

    /// A request that takes no partial answer hears of a skipped wider walk
    /// as a warning. No shard is lost for it, a route that needs every shard
    /// is served, and it does not outlive a run that is dropped or started
    /// over: the next run asks the shard again and says what it did then.
    #[test]
    fn a_skipped_wider_walk_warns_and_refuses_nothing() {
        let asks = RequestAsks {
            allow_partial_results: Some(false),
            ..Default::default()
        };
        let policy = RequestPolicy::resolve(asks, FanoutLimits::default(), true, None).unwrap();
        let shards = vec!["http://shard-a".into(), "http://shard-b".into()];
        let scope = RequestScope::new(policy, shards, Arc::new(HealthLedger::default()));
        scope.every_shard_answered(None);
        assert_eq!(scope.outcome().status, QueryStatus::Success);
        let widening = StreamWidening {
            paused: 3,
            went_on: 1,
            skipped_wait_ended: 1,
            skipped_failed: 1,
            at_once: 0,
        };
        scope.widening_skipped(1, QueryStage::Dense, &widening);
        let outcome = scope.outcome();
        assert_eq!(outcome.status, QueryStatus::Warn);
        let [issue] = &outcome.issues[..] else {
            panic!("one issue: {:?}", outcome.issues);
        };
        let named = (issue.reason(), issue.shard, issue.stage());
        let skipped = QueryIssueReason::WideningSkipped;
        assert_eq!(named, (skipped, Some(1), QueryStage::Dense));
        assert_eq!(issue.target, "http://shard-b");
        assert!(issue.detail.contains("on 2 shard(s)"), "{issue:?}");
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
