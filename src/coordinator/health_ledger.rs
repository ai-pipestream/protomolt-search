//! Which shards a query found unhealthy, and whether they have answered
//! cleanly since. Events are ordered by a counter, never by a clock, so the
//! same sequence of queries and probes always reads the same way. The
//! ledger also keeps what each target last said of itself: how many leaf
//! shards it answers for, so that losing a relay counts the leaves behind
//! it, and whether it walks a graph.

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
    /// The leaf shards the target last reported; 0 before any report.
    leaves: u32,
    /// Whether its vector backend walks a graph, once it has said so.
    walks: Option<bool>,
}

/// One coordinator's record, keyed by each shard's primary address and
/// shared by every clone of the coordinator.
#[derive(Default)]
pub(crate) struct HealthLedger {
    events: AtomicU64,
    shards: Mutex<HashMap<String, ShardRecord>>,
    /// Searches left that measure a seeded cap by a seed pass, because a
    /// shard refused a first depth (`StreamWidenOffer.first_depth`).
    seed_pass_for: AtomicU64,
}

/// How many searches after a refusal of a first depth take the seed pass
/// before one asks again: an upgrade that is still going on costs one in
/// this many a refused round trip.
pub(crate) const SEED_PASS_AFTER_REFUSAL: u64 = 1024;

impl HealthLedger {
    /// A shard refused a first depth: it runs a version that predates it.
    pub(crate) fn refused_first_depth(&self) {
        self.seed_pass_for
            .store(SEED_PASS_AFTER_REFUSAL, Ordering::Release);
    }

    /// Whether this search measures its seeded cap by a seed pass, since a
    /// shard refused a first depth not long ago. Counts the search.
    pub(crate) fn takes_seed_pass(&self) -> bool {
        self.seed_pass_for
            .try_update(Ordering::AcqRel, Ordering::Acquire, |left| {
                left.checked_sub(1)
            })
            .is_ok()
    }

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

    /// The target at `primary` reported that it answers for `leaves` leaf
    /// shards. A report of none says nothing and is not kept.
    pub(crate) fn leaves_reported(&self, primary: &str, leaves: u32) {
        if leaves == 0 {
            return;
        }
        let mut shards = self.shards.lock().expect("health ledger poisoned");
        shards.entry(primary.to_string()).or_default().leaves = leaves;
    }

    /// The leaf shards behind each of `primaries`: what it reported last,
    /// or one while it has reported nothing.
    pub(crate) fn leaves(&self, primaries: &[String]) -> Vec<u32> {
        let shards = self.shards.lock().expect("health ledger poisoned");
        let reported = |primary: &String| shards.get(primary).map_or(0, |shard| shard.leaves);
        primaries.iter().map(|p| reported(p).max(1)).collect()
    }

    /// The target at `primary` reported whether its vector backend answers a
    /// plain search by walking a graph.
    pub(crate) fn walks_reported(&self, primary: &str, walks: bool) {
        let mut shards = self.shards.lock().expect("health ledger poisoned");
        shards.entry(primary.to_string()).or_default().walks = Some(walks);
    }

    /// Whether any of `primaries` walks a graph, by what each reported last;
    /// `None` while one of them has reported nothing.
    pub(crate) fn walks(&self, primaries: &[String]) -> Option<bool> {
        let shards = self.shards.lock().expect("health ledger poisoned");
        let mut reported = primaries.iter().map(|p| shards.get(p)?.walks);
        reported.try_fold(false, |any, walks| Some(any | walks?))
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

    /// Whether the primary has not answered a query in full since the last issue of
    /// the shard.
    pub(crate) fn failed_last(&self, primary: &str) -> bool {
        let shards = self.shards.lock().expect("health ledger poisoned");
        let shard = shards.get(primary);
        shard.is_some_and(|shard| shard.issue > shard.query_ok)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHARD: &str = "http://shard-a";

    #[test]
    fn whether_shards_walk_is_known_once_each_of_them_said_so() {
        let ledger = HealthLedger::default();
        let fleet = [SHARD.to_string(), "http://shard-b".to_string()];
        assert_eq!(ledger.walks(&fleet), None);
        ledger.walks_reported(&fleet[0], true);
        assert_eq!(ledger.walks(&fleet), None, "one has said nothing");
        assert_eq!(ledger.walks(&fleet[..1]), Some(true));
        ledger.walks_reported(&fleet[1], false);
        assert_eq!(ledger.walks(&fleet), Some(true), "one that walks counts");
        ledger.walks_reported(&fleet[0], false);
        assert_eq!(ledger.walks(&fleet), Some(false), "the last word counts");
        ledger.issue(&fleet[0], QueryIssueReason::ShardTimeout);
        assert_eq!(ledger.walks(&fleet), Some(false));
    }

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
    fn a_shard_failed_last_until_it_answers_a_query_whatever_a_probe_says() {
        let ledger = HealthLedger::default();
        assert!(!ledger.failed_last(SHARD));
        for reason in [
            QueryIssueReason::ShardTimeout,
            QueryIssueReason::ReplicaFailover,
        ] {
            ledger.issue(SHARD, reason);
            assert!(ledger.failed_last(SHARD));
            ledger.probe_ok(SHARD);
            assert!(ledger.failed_last(SHARD), "a probe reads no rows");
            ledger.query_ok(SHARD);
            assert!(!ledger.failed_last(SHARD));
        }
        ledger.issue(SHARD, QueryIssueReason::ShardUnavailable);
        ledger.query_ok(SHARD);
        assert_eq!(
            ledger.standing(SHARD),
            Some(QueryIssueReason::ShardUnavailable),
            "the mark waits for a probe"
        );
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
    fn a_target_counts_as_the_leaves_it_last_reported_and_as_one_before() {
        let ledger = HealthLedger::default();
        let both = [SHARD.to_string(), "http://shard-b".to_string()];
        assert_eq!(ledger.leaves(&both), [1, 1]);
        ledger.issue(SHARD, QueryIssueReason::ShardTimeout);
        assert_eq!(ledger.leaves(&both), [1, 1], "a mark is no report");
        ledger.leaves_reported(SHARD, 4);
        ledger.leaves_reported(SHARD, 0);
        assert_eq!(ledger.leaves(&both), [4, 1], "a report of none is not kept");
        ledger.leaves_reported(SHARD, 3);
        assert_eq!(ledger.leaves(&both), [3, 1]);
        assert_eq!(
            ledger.standing(SHARD),
            Some(QueryIssueReason::ShardTimeout),
            "reports leave the shard's health as it was"
        );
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
