//! What a request records about the replicas that answered it.

use tonic::Status;

use super::RequestScope;
use crate::pb::{QueryIssue, QueryIssueReason, QueryStage};
use crate::query_status::is_by_replica;

impl RequestScope {
    /// The primary of `shard`, whichever copy the request reads.
    pub(crate) fn primary(&self, shard: usize) -> &String {
        &self.primaries[shard]
    }

    /// Record that a shard's replica answered because its primary failed.
    /// The shard is not missing, so this is recorded whatever the request
    /// allows. Several calls of one stage may each find the primary gone:
    /// the answer tells of it once, and no more of what the replica gave before.
    pub(crate) fn failover(&self, shard: usize, stage: QueryStage, primary_error: &Status) {
        use QueryIssueReason::{ReplicaAnswered, ReplicaFailover};
        let told = |issue: &QueryIssue| {
            issue.reason() == ReplicaAnswered && issue.shard == Some(shard as u32)
        };
        let mut state = self.state();
        let primary = &self.primaries[shard];
        state.copies.failed(shard, primary, primary_error);
        state.issues.retain(|issue| !told(issue));
        drop(state);
        self.tell_once(
            shard,
            stage,
            (ReplicaFailover, primary_error.message()),
            |issue| issue.reason() == ReplicaFailover && issue.stage() == stage,
        );
        self.ledger.issue(&self.primaries[shard], ReplicaFailover);
    }

    /// Record that a shard's replica answered. It can lack the newest rows, and does
    /// not know how many. A request reads a shard from the copy that answered it
    /// first, so one issue tells of all its stages. The primary was only slower than the
    /// replica, which says nothing about its health.
    pub(crate) fn by_replica(&self, shard: usize, stage: QueryStage) {
        let detail =
            "the shard's replica answered before its primary, and can lack its newest rows";
        let answered = QueryIssueReason::ReplicaAnswered;
        self.tell_once(shard, stage, (answered, detail), is_by_replica);
    }

    /// Forget the replicas that answered these stages before their primaries: the
    /// stages run again, and the answer has nothing of what those gave.
    pub(crate) fn replicas_dropped(&self, stages: &[QueryStage]) {
        let is_dropped = |issue: &QueryIssue| {
            issue.reason() == QueryIssueReason::ReplicaAnswered && stages.contains(&issue.stage())
        };
        self.state().issues.retain(|issue| !is_dropped(issue));
    }

    /// Record an issue of `shard`, unless one of its issues `tells` it already.
    fn tell_once(
        &self,
        shard: usize,
        stage: QueryStage,
        (reason, detail): (QueryIssueReason, &str),
        tells: impl Fn(&QueryIssue) -> bool,
    ) {
        let mut state = self.state();
        let mut of_shard = (state.issues.iter()).filter(|it| it.shard == Some(shard as u32));
        if !of_shard.any(tells) {
            state.issues.push(QueryIssue {
                reason: reason as i32,
                stage: stage as i32,
                shard: Some(shard as u32),
                target: self.primaries[shard].clone(),
                detail: detail.to_string(),
                rows_retained: 0,
            });
        }
    }
}
