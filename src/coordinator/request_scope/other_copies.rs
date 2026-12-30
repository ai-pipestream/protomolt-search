//! Which copies of the shards failed a request, and the scope of the request's
//! second run, which reads their other copies.

use tonic::Status;

use super::{Coverage, RequestScope, ScopeState};
use crate::pb::{QueryIssue, QueryIssueReason, QueryStage};
use crate::query_status::{is_of_both_copies, is_shard_loss, replica_may_answer, shard_reason};

/// The copies a run of the request reads, and those that failed it.
pub(super) struct CopiesRead {
    /// The address each shard is read at.
    read: Vec<String>,
    failed: Vec<FailedCopy>,
    /// The shards the run could not go on without when their copy failed.
    needed: Vec<usize>,
}

struct FailedCopy {
    shard: usize,
    address: String,
    error: Status,
}

impl CopiesRead {
    pub(super) fn new(primaries: &[String]) -> Self {
        Self {
            read: primaries.to_vec(),
            failed: Vec::new(),
            needed: Vec::new(),
        }
    }

    /// The copy `shard` is read at failed with `error`. One that refused the
    /// request did not fail: its other copy has nothing to add.
    pub(super) fn failed(&mut self, shard: usize, error: &Status) {
        let address = self.read[shard].clone();
        self.note(shard, address, error);
    }

    /// As [`Self::failed`], for a shard whose failure ends the run.
    pub(super) fn ended_by(&mut self, shard: usize, error: &Status) {
        self.failed(shard, error);
        if replica_may_answer(error) {
            self.needed.push(shard);
        }
    }

    /// The run is dropped and another begins on the same copies.
    pub(super) fn forget_run(&mut self) {
        self.needed.clear();
    }

    /// The primary of `shard` failed and its replica answered.
    pub(super) fn primary_failed(&mut self, shard: usize, primary: &str, error: &Status) {
        self.note(shard, primary.to_string(), error);
    }

    fn note(&mut self, shard: usize, address: String, error: &Status) {
        if replica_may_answer(error) && !self.has_failed(shard, &address) {
            self.failed.push(FailedCopy {
                shard,
                address,
                error: error.clone(),
            });
        }
    }

    fn has_failed(&self, shard: usize, address: &str) -> bool {
        let mut failed = self.failed.iter().filter(|copy| copy.shard == shard);
        failed.any(|copy| copy.address == address || is_of_both_copies(&copy.error))
    }
}

/// A shard to read at another copy than the one that failed.
pub(in crate::coordinator) struct OtherCopy {
    pub(in crate::coordinator) shard: usize,
    /// The copy to read.
    pub(in crate::coordinator) address: String,
    failed: String,
    error: Status,
}

impl OtherCopy {
    /// What the answer tells of the copy that made the search start over.
    pub(in crate::coordinator) fn issue(&self) -> QueryIssue {
        QueryIssue {
            reason: QueryIssueReason::StartedOver as i32,
            stage: QueryStage::Unspecified as i32,
            shard: Some(self.shard as u32),
            target: self.failed.clone(),
            detail: self.error.message().to_string(),
            rows_retained: 0,
        }
    }
}

impl RequestScope {
    /// The request reads each shard at its address in `copies` from here on.
    pub(in crate::coordinator) fn reads_copies(&self, copies: &[String]) {
        self.state().copies.read = copies.to_vec();
    }

    /// Mark the health of a shard whose failure fails the request. Nothing
    /// of the request changes: no answer goes on without the shard. A request with no
    /// limit but its caller's deadline says nothing about a shard when that ends it.
    pub(crate) fn failed(&self, shard: usize, error: &Status) {
        self.state().copies.ended_by(shard, error);
        self.mark_health(shard, error);
    }

    fn mark_health(&self, shard: usize, error: &Status) {
        let reason = shard_reason(error);
        let ended_by_its_caller = self.policy.without_query_timeout
            && reason == QueryIssueReason::ShardTimeout
            && self.ends_the_budget(tokio::time::Instant::now());
        if !ended_by_its_caller {
            self.ledger.issue(&self.primaries[shard], reason);
        }
    }

    /// `shard` failed a call whose answer the request does without. That ends no
    /// run, so it does not stand in the way of another one either.
    pub(in crate::coordinator) fn did_without(&self, shard: usize, error: &Status) {
        self.state().copies.failed(shard, error);
        self.mark_health(shard, error);
    }

    /// The shards of which one copy failed this request and the other did not.
    /// `replicas` names each shard's replica.
    pub(in crate::coordinator) fn other_copies(
        &self,
        replicas: &[Option<String>],
    ) -> Vec<OtherCopy> {
        let state = self.state();
        let copies = &state.copies;
        let mut others: Vec<OtherCopy> = Vec::new();
        for failed in &copies.failed {
            let shard = failed.shard;
            let Some(replica) = replicas.get(shard).and_then(Option::as_ref) else {
                continue;
            };
            let both = [replica, &self.primaries[shard]];
            let mut both = both.into_iter();
            let other = both.find(|copy| !copies.has_failed(shard, copy));
            if let Some(address) = other {
                others.push(OtherCopy {
                    shard,
                    address: address.clone(),
                    failed: failed.address.clone(),
                    error: failed.error.clone(),
                });
            }
        }
        others
    }

    /// Whether a second run that reads `others` may have what this one lacked: a
    /// shard it went on without or, when a copy's error `ended` it, every shard whose
    /// failure did. One of those is enough where a partial answer will do, since the
    /// second run may go on without the rest. A replica that answered already in this
    /// run adds nothing.
    pub(in crate::coordinator) fn gains_from(&self, others: &[OtherCopy], ended: bool) -> bool {
        let state = self.state();
        let is_lost =
            |shard: usize| matches!(state.shards[shard], Coverage::Partial | Coverage::Missing);
        let has_other = |shard: usize| others.iter().any(|other| other.shard == shard);
        let needed = state.copies.needed.iter().copied();
        let mut needed = needed.filter(|shard| !is_lost(*shard)).peekable();
        match ended && needed.peek().is_some() {
            true if self.policy.allow_partial => needed.any(has_other),
            true => needed.all(has_other),
            false => others.iter().any(|other| is_lost(other.shard)),
        }
    }

    /// The scope of this request's second run, which reads `others`. It has
    /// what is left of the request's time. The run starts from nothing, except
    /// that a shard the first one went on without stays out when it has no
    /// other copy: it would only be waited for again.
    pub(in crate::coordinator) fn started_over(&self, others: &[OtherCopy]) -> Self {
        let mut state = ScopeState::new(&self.primaries);
        let first = self.state();
        for (shard, coverage) in first.shards.iter().enumerate() {
            let lost = matches!(coverage, Coverage::Partial | Coverage::Missing);
            if !lost || others.iter().any(|other| other.shard == shard) {
                continue;
            }
            state.shards[shard] = Coverage::Missing;
            state.lost_targets.insert(self.primaries[shard].clone());
            let of_shard = |issue: &&QueryIssue| issue.shard == Some(shard as u32);
            let losses = first.issues.iter().filter(of_shard);
            for issue in losses.filter(|issue| is_shard_loss(issue)) {
                state.timed_out |= issue.reason() == QueryIssueReason::ShardTimeout;
                state.issues.push(QueryIssue {
                    rows_retained: 0,
                    ..issue.clone()
                });
            }
        }
        drop(first);
        state.issues.extend(others.iter().map(OtherCopy::issue));
        for other in others {
            state.copies.read[other.shard] = other.address.clone();
        }
        let mut copied = self.copied.clone();
        for other in others {
            copied[other.shard] = false;
        }
        let scope = Self {
            policy: self.policy,
            fanout_deadline: self.fanout_deadline,
            query_deadline: self.query_deadline,
            primaries: self.primaries.clone(),
            copied,
            ledger: std::sync::Arc::clone(&self.ledger),
            state: std::sync::Mutex::new(state),
            results: std::sync::Mutex::default(),
        };
        for other in others {
            if other.failed == self.primaries[other.shard] {
                scope.failover(other.shard, QueryStage::Admission, &other.error);
            }
        }
        scope
    }
}
