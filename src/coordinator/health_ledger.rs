//! Which shards a query found unhealthy, and whether they have answered
//! cleanly since. Events are ordered by a counter, never by a clock, so the
//! same sequence of queries and probes always reads the same way.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use crate::pb::QueryIssueReason;

#[derive(Clone, Copy, Default)]
struct ShardRecord {
    issue: u64,
    reason: i32,
    probe_ok: u64,
    query_ok: u64,
}

/// One coordinator's record, keyed by each shard's primary address and
/// shared by every clone of the coordinator.
#[derive(Default)]
pub(crate) struct HealthLedger {
    events: AtomicU64,
    shards: Mutex<HashMap<String, ShardRecord>>,
}

impl HealthLedger {
    fn record(&self, primary: &str, apply: impl FnOnce(&mut ShardRecord, u64)) {
        let event = self.events.fetch_add(1, Ordering::AcqRel) + 1;
        let mut shards = self.shards.lock().expect("health ledger poisoned");
        apply(shards.entry(primary.to_string()).or_default(), event);
    }

    /// A query timed out on the shard, found it unavailable, or was served
    /// by its replica. Other reasons say nothing about the shard's health.
    pub(crate) fn issue(&self, primary: &str, reason: QueryIssueReason) {
        if !matches!(
            reason,
            QueryIssueReason::ShardTimeout
                | QueryIssueReason::ShardUnavailable
                | QueryIssueReason::ReplicaFailover
        ) {
            return;
        }
        self.record(primary, |shard, event| {
            shard.issue = event;
            shard.reason = reason as i32;
        });
    }

    /// The shard's primary answered a query in full.
    pub(crate) fn query_ok(&self, primary: &str) {
        self.record(primary, |shard, event| shard.query_ok = event);
    }

    /// The shard's primary answered a health probe.
    pub(crate) fn probe_ok(&self, primary: &str) {
        self.record(primary, |shard, event| shard.probe_ok = event);
    }

    /// The issue that stands against a shard: the last one recorded, until
    /// the primary has answered both a probe and a query after it.
    pub(crate) fn standing(&self, primary: &str) -> Option<QueryIssueReason> {
        let shards = self.shards.lock().expect("health ledger poisoned");
        let shard = shards.get(primary)?;
        if shard.issue == 0 || (shard.probe_ok > shard.issue && shard.query_ok > shard.issue) {
            return None;
        }
        QueryIssueReason::try_from(shard.reason).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHARD: &str = "http://shard-a";

    #[test]
    fn an_issue_stands_until_a_probe_and_a_query_both_succeed_after_it() {
        let ledger = HealthLedger::default();
        assert_eq!(ledger.standing(SHARD), None);
        ledger.query_ok(SHARD);
        ledger.probe_ok(SHARD);
        ledger.issue(SHARD, QueryIssueReason::ShardTimeout);
        assert_eq!(
            ledger.standing(SHARD),
            Some(QueryIssueReason::ShardTimeout),
            "successes before the issue do not clear it"
        );
        ledger.probe_ok(SHARD);
        assert_eq!(ledger.standing(SHARD), Some(QueryIssueReason::ShardTimeout));
        ledger.query_ok(SHARD);
        assert_eq!(ledger.standing(SHARD), None);
        ledger.issue(SHARD, QueryIssueReason::ReplicaFailover);
        ledger.query_ok(SHARD);
        assert_eq!(
            ledger.standing(SHARD),
            Some(QueryIssueReason::ReplicaFailover)
        );
        ledger.probe_ok(SHARD);
        assert_eq!(ledger.standing(SHARD), None);
    }

    #[test]
    fn a_newer_issue_needs_newer_successes_and_other_shards_are_untouched() {
        let ledger = HealthLedger::default();
        ledger.issue(SHARD, QueryIssueReason::ShardUnavailable);
        ledger.probe_ok(SHARD);
        ledger.query_ok(SHARD);
        ledger.issue(SHARD, QueryIssueReason::ShardTimeout);
        assert_eq!(ledger.standing(SHARD), Some(QueryIssueReason::ShardTimeout));
        assert_eq!(ledger.standing("http://shard-b"), None);
    }

    #[test]
    fn reasons_that_are_not_about_shard_health_leave_no_mark() {
        let ledger = HealthLedger::default();
        for reason in [
            QueryIssueReason::StageTimeout,
            QueryIssueReason::StageUnavailable,
            QueryIssueReason::MissingCandidate,
            QueryIssueReason::ResourceExhausted,
            QueryIssueReason::InvalidRequest,
        ] {
            ledger.issue(SHARD, reason);
        }
        assert_eq!(ledger.standing(SHARD), None);
    }
}
