//! One public request's execution policy and the record of what its shards
//! did. The entry point of a request installs a scope; every fan-out of the
//! request reads its timeout from it and reports shards to it, and the entry
//! point turns the record into the response's status, coverage and issues.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;
use tonic::Status;

pub(crate) use self::lexical_basis::LexicalBasis;
use super::health_ledger::HealthLedger;
use super::request_policy::RequestPolicy;
use crate::pb::QueryIssueReason::StageTimeout;
use crate::pb::{
    DocumentIdentity, QueryCoverage, QueryIssue, QueryIssueReason, QueryStage, QueryStatus,
    ShardQueryStats,
};
use crate::query_status::{
    complete_or_refused, is_shard_loss, kept_row_needs, lacks_rows, lost_shard_failure,
    may_degrade, no_shard_answered, scan_status, shard_reason, QueryOutcome,
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Coverage {
    Unplanned,
    Complete,
    Partial,
    Missing,
}

/// A row the answer keeps from a shard that stopped answering.
pub(crate) struct KeptRow {
    pub(crate) id: u64,
    /// The identity the row arrived with: `Some(None)` for a row that has
    /// none, `None` for a row whose stream carried no identities.
    pub(crate) identity: Option<Option<DocumentIdentity>>,
}

/// A shard that stopped answering, as a fan-out reports it.
pub(crate) struct ShardLoss<'a> {
    pub(crate) shard: usize,
    pub(crate) stage: QueryStage,
    /// The address that was asked.
    pub(crate) target: &'a str,
    pub(crate) error: &'a Status,
    /// How many rows the answer keeps from the shard.
    pub(crate) rows: u64,
    /// Those rows, when this request holds them; a later stage that needs
    /// the shard for one of them is refused.
    pub(crate) retained: Vec<KeptRow>,
    pub(crate) elapsed: Duration,
}

/// A shard that answered a stage: in full, or for a relay, without the
/// shards below it that its coverage names.
pub(crate) struct ShardAnswer<'a> {
    pub(crate) shard: usize,
    pub(crate) stage: QueryStage,
    pub(crate) target: &'a str,
    pub(crate) rows: u64,
    pub(crate) elapsed: Duration,
}

struct ScopeState {
    shards: Vec<Coverage>,
    /// What a relay shard reported about the shards below it.
    below: Vec<Option<QueryCoverage>>,
    /// The issues each relay shard passed up, under its own index. Kept
    /// apart from `issues`: a run that is dropped takes them with it, and
    /// the next run asks the relay again.
    relayed: Vec<Vec<QueryIssue>>,
    /// Whether a relay shard reported a timeout below it in this run.
    relay_timed_out: Vec<bool>,
    lost_targets: HashSet<String>,
    /// The nodes a relay's caller already goes on without.
    told_left_out: Vec<String>,
    issues: Vec<QueryIssue>,
    stats: Vec<ShardQueryStats>,
    /// Rows kept from shards that stopped answering, each with the
    /// identity it arrived with.
    retained: HashMap<u64, Option<Option<DocumentIdentity>>>,
    /// A shard the request went on without timed out, or a relay it then
    /// lost had reported a timeout below it.
    timed_out: bool,
    /// Set once no shard may be left out any more: by a route whose answer
    /// stands only on every shard it asks, and by a stage that runs once
    /// the answer's rows are merged.
    shards_held: bool,
    /// Set by a route whose answer stands only on every row of its shards.
    every_row_needed: bool,
    /// The shards that said they are still bringing back rows.
    coming_back: Vec<Option<coming_back::ComingBack>>,
    /// What the lexical selection was scored under. A later stage that
    /// scores more rows for it reads these: summed again after a loss, the
    /// statistics would lack the lost shard and no score would compare.
    lexical_basis: Option<LexicalBasis>,
    /// Which shards' rows the answer may hold under the ids the clustered
    /// vector backend knows them by.
    #[cfg(feature = "net")]
    behind_backend: Vec<bool>,
}

impl ScopeState {
    /// Every issue recorded: those relays passed up, the shards that lack
    /// rows, then the request's own in the order they happened, so the last
    /// loss is the latest.
    fn all_issues(&self) -> impl Iterator<Item = QueryIssue> + '_ {
        let relayed = self.relayed.iter().flatten().cloned();
        relayed
            .chain(coming_back::issues(&self.coming_back, &self.relayed))
            .chain(self.issues.iter().cloned())
    }

    /// How shard `shard`, which stands for `leaves` of them, counts in the
    /// answer. `None` for one no fan-out planned. One that only gave its
    /// statistics counts when it gave them without some of its rows.
    fn coverage_of(&self, shard: usize, leaves: u32) -> Option<QueryCoverage> {
        let told = self.coming_back[shard].as_ref();
        let counted = |complete, partial, missing| QueryCoverage {
            shards_planned: leaves,
            shards_complete: complete,
            shards_partial: partial,
            shards_missing: missing,
            timed_out: false,
        };
        let coverage = match (self.shards[shard], self.below[shard]) {
            (Coverage::Unplanned, _) if told.is_none() => return None,
            (Coverage::Complete | Coverage::Partial, Some(below)) => below,
            (Coverage::Unplanned | Coverage::Complete, _) => counted(leaves, 0, 0),
            (Coverage::Partial, None) => counted(0, leaves, 0),
            (Coverage::Missing, _) => counted(0, 0, leaves),
        };
        Some(coming_back::short_of(coverage, told))
    }
}

pub(crate) struct RequestScope {
    policy: RequestPolicy,
    fanout_deadline: Instant,
    query_deadline: Instant,
    /// Each shard's primary address, in fan-out order.
    primaries: Vec<String>,
    ledger: Arc<HealthLedger>,
    state: Mutex<ScopeState>,
    /// The memory of the rows its finished streams collected.
    results: Mutex<Vec<super::ResultHold>>,
}

impl RequestScope {
    pub(crate) fn new(
        policy: RequestPolicy,
        primaries: Vec<String>,
        ledger: Arc<HealthLedger>,
    ) -> Self {
        let now = Instant::now();
        let shards = primaries.len();
        Self {
            policy,
            fanout_deadline: now + policy.fanout_budget(),
            query_deadline: now + policy.budget,
            primaries,
            ledger,
            results: Mutex::default(),
            state: Mutex::new(ScopeState {
                shards: vec![Coverage::Unplanned; shards],
                below: vec![None; shards],
                relayed: vec![Vec::new(); shards],
                relay_timed_out: vec![false; shards],
                lost_targets: HashSet::new(),
                told_left_out: Vec::new(),
                issues: Vec::new(),
                stats: Vec::new(),
                retained: HashMap::new(),
                timed_out: false,
                shards_held: false,
                every_row_needed: false,
                coming_back: vec![None; shards],
                lexical_basis: None,
                #[cfg(feature = "net")]
                behind_backend: vec![false; shards],
            }),
        }
    }

    /// Hold the rows of a finished stream until the request has its answer.
    pub(crate) fn hold_results(&self, hold: super::ResultHold) {
        let mut results = self.results.lock().expect("request scope poisoned");
        results.push(hold);
    }

    /// Gives back what [`Self::hold_results`] holds when it is dropped. Tasks
    /// that still close streams keep the scope itself for longer.
    pub(crate) fn until_answered(&self) -> impl Drop + '_ {
        struct Answered<'a>(&'a RequestScope);
        impl Drop for Answered<'_> {
            fn drop(&mut self) {
                let results = self.0.results.lock();
                results
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .clear();
            }
        }
        Answered(self)
    }

    fn state(&self) -> std::sync::MutexGuard<'_, ScopeState> {
        self.state.lock().expect("request scope poisoned")
    }

    /// Whether the request, as it stands, goes on without a shard that
    /// fails.
    pub(crate) fn allows_partial(&self) -> bool {
        self.policy.allow_partial && !self.state().shards_held
    }

    /// Hold the request to answers every asked shard stands behind, from
    /// here on: `route` counts rows or returns an exact set. Fails when the
    /// request already goes on without a shard, or without some of its rows.
    pub(crate) fn require_every_shard(&self, route: &str) -> Result<(), Status> {
        let mut state = self.state();
        state.shards_held = true;
        state.every_row_needed = true;
        let short = |issue: &QueryIssue| is_shard_loss(issue) || lacks_rows(issue);
        let found = state.all_issues().find(short);
        found.map_or(Ok(()), |issue| Err(lost_shard_failure(route, &issue)))
    }

    /// Hold the request to the shards it still asks, from here on: the
    /// answer's rows are merged, so a shard that fails a later call cannot
    /// be left out of it and fails the query instead.
    pub(crate) fn hold_shards(&self) {
        self.state().shards_held = true;
    }

    pub(crate) fn budget(&self) -> Duration {
        self.policy.budget
    }

    pub(crate) fn query_deadline(&self) -> Instant {
        self.query_deadline
    }

    /// When a fan-out that starts now must stop waiting for its shards: the
    /// shard timeout from now, or the end of the request's fan-out budget.
    /// A fan-out that starts so late that less than the assembly reserve is
    /// left of that budget, as one does after a shard ran the budget out,
    /// waits half of what the request has left, so that whatever follows it
    /// still has time.
    pub(crate) fn fanout_deadline(&self) -> Instant {
        let now = Instant::now();
        let left = self.query_deadline.saturating_duration_since(now);
        let end = self.fanout_deadline.max(now + left / 2);
        (now + self.policy.shard_timeout).min(end)
    }

    pub(crate) fn is_lost(&self, shard: usize) -> bool {
        matches!(
            self.state().shards.get(shard),
            Some(Coverage::Partial | Coverage::Missing)
        )
    }

    /// Note whether rows of `shard` may stand in the answer under the ids
    /// the clustered vector backend knows them by: they have to be the
    /// shard's until the answer is complete.
    #[cfg(feature = "net")]
    pub(crate) fn stands_behind_backend(&self, shard: usize, stands: bool) {
        self.state().behind_backend[shard] = stands;
    }

    /// Whether each shard was noted by [`Self::stands_behind_backend`].
    #[cfg(feature = "net")]
    pub(crate) fn behind_backend(&self) -> Vec<bool> {
        self.state().behind_backend.clone()
    }

    /// Whether the request goes on without any shard.
    pub(crate) fn any_lost(&self) -> bool {
        let lost = |shard: &Coverage| matches!(shard, Coverage::Partial | Coverage::Missing);
        self.state().shards.iter().any(lost)
    }

    pub(crate) fn lost_target(&self, addr: &str) -> bool {
        self.state().lost_targets.contains(addr)
    }

    /// Whether the answer may go on without the shard that returned `error`.
    pub(crate) fn may_lose(&self, error: &Status) -> bool {
        self.allows_partial() && may_degrade(shard_reason(error))
    }

    /// Record a shard the answer goes on without. The caller has checked
    /// [`Self::may_lose`].
    pub(crate) fn lose(&self, loss: ShardLoss<'_>) {
        let reason = shard_reason(loss.error);
        let mut state = self.state();
        let kept = loss.rows > 0 || state.shards[loss.shard] == Coverage::Partial;
        state.shards[loss.shard] = if kept {
            Coverage::Partial
        } else {
            Coverage::Missing
        };
        // What a relay said of the shards below it before it was lost now
        // belongs to its loss, which no dropped run takes away.
        state.below[loss.shard] = None;
        state.timed_out |= std::mem::take(&mut state.relay_timed_out[loss.shard]);
        let relayed = std::mem::take(&mut state.relayed[loss.shard]);
        state.issues.extend(relayed);
        state.lost_targets.insert(loss.target.to_string());
        state
            .retained
            .extend(loss.retained.into_iter().map(|row| (row.id, row.identity)));
        state.timed_out |= reason == QueryIssueReason::ShardTimeout;
        state.issues.push(QueryIssue {
            reason: reason as i32,
            stage: loss.stage as i32,
            shard: Some(loss.shard as u32),
            target: loss.target.to_string(),
            detail: loss.error.message().to_string(),
            rows_retained: loss.rows,
        });
        if self.policy.include_shard_stats {
            state.stats.push(ShardQueryStats {
                shard: loss.shard as u32,
                stage: loss.stage as i32,
                status: if kept {
                    QueryStatus::Warn
                } else {
                    QueryStatus::Failed
                } as i32,
                target: loss.target.to_string(),
                served_by_replica: self.primaries[loss.shard] != loss.target,
                rows_received: loss.rows,
                elapsed_ms: loss.elapsed.as_secs_f32() * 1e3,
            });
        }
        drop(state);
        self.ledger.issue(&self.primaries[loss.shard], reason);
    }

    /// Mark the health of a shard whose failure fails the request. Nothing
    /// of the request changes: no answer goes on without the shard.
    pub(crate) fn failed(&self, shard: usize, error: &Status) {
        self.ledger
            .issue(&self.primaries[shard], shard_reason(error));
    }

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

    /// Record that a shard's replica answered because its primary failed.
    /// The rows are complete, so this is recorded whatever the request
    /// allows. Several calls of one stage may each find the primary gone:
    /// the answer tells of it once.
    pub(crate) fn failover(&self, shard: usize, stage: QueryStage, primary_error: &Status) {
        let primary = &self.primaries[shard];
        let mut state = self.state();
        let told = state.issues.iter().any(|issue| {
            issue.reason() == QueryIssueReason::ReplicaFailover
                && issue.stage() == stage
                && issue.shard == Some(shard as u32)
        });
        if !told {
            state.issues.push(QueryIssue {
                reason: QueryIssueReason::ReplicaFailover as i32,
                stage: stage as i32,
                shard: Some(shard as u32),
                target: primary.clone(),
                detail: primary_error.message().to_string(),
                rows_retained: 0,
            });
        }
        drop(state);
        self.ledger
            .issue(primary, QueryIssueReason::ReplicaFailover);
    }

    /// Record a shard that answered a stage. A relay that went on without
    /// shards below it has answered, but not in full: its statistic is WARN,
    /// and only a full answer of the primary sees the primary well.
    pub(crate) fn answered(&self, answer: ShardAnswer<'_>) {
        let mut state = self.state();
        let whole = state.coming_back[answer.shard].is_none()
            && state.below[answer.shard].is_none_or(|below| {
                below.shards_partial == 0 && below.shards_missing == 0 && !below.timed_out
            });
        let by_primary = self.primaries[answer.shard] == answer.target;
        if state.shards[answer.shard] == Coverage::Unplanned {
            state.shards[answer.shard] = Coverage::Complete;
        }
        if self.policy.include_shard_stats {
            state.stats.push(ShardQueryStats {
                shard: answer.shard as u32,
                stage: answer.stage as i32,
                status: scan_status(whole) as i32,
                target: answer.target.to_string(),
                served_by_replica: !by_primary,
                rows_received: answer.rows,
                elapsed_ms: answer.elapsed.as_secs_f32() * 1e3,
            });
        }
        drop(state);
        if by_primary && whole {
            self.ledger.query_ok(answer.target);
        }
    }

    /// `shard` has given an answer the request may stand on already, though
    /// it goes on to give more: [`Self::answered`] follows.
    pub(crate) fn gave_an_answer(&self, shard: usize) {
        let mut state = self.state();
        if state.shards[shard] == Coverage::Unplanned {
            state.shards[shard] = Coverage::Complete;
        }
    }

    /// Count each shard no fan-out reported, except those `skipped`, as
    /// standing behind the answer in full. Nothing is recorded about any
    /// shard's health or statistics.
    pub(crate) fn every_shard_answered(&self, skipped: Option<&[bool]>) {
        for (shard, coverage) in self.state().shards.iter_mut().enumerate() {
            let skipped = skipped.is_some_and(|skipped| skipped[shard]);
            if *coverage == Coverage::Unplanned && !skipped {
                *coverage = Coverage::Complete;
            }
        }
    }

    /// Take over what a shard said about its own answer. A relay may report
    /// the shards below it it went on without: its coverage counts in place
    /// of the relay's one shard, and each of its issues is listed under the
    /// relay's own shard index and marks the relay's health as an issue of
    /// its own would. The relay itself still answers, so later stages keep
    /// asking it.
    pub(crate) fn below(
        &self,
        shard: usize,
        status: i32,
        coverage: Option<QueryCoverage>,
        issues: Vec<QueryIssue>,
    ) -> Result<(), Status> {
        let partial =
            self.allows_partial() || (self.serves_without_rows() && issues.iter().all(lacks_rows));
        complete_or_refused(shard, status, &issues, partial)?;
        // A node the relay was told to leave out is listed already.
        let known = self.state().left_out(shard);
        let issues: Vec<QueryIssue> = issues
            .into_iter()
            .filter(|issue| !(is_shard_loss(issue) && known.contains(&issue.target)))
            .collect();
        for reason in issues.iter().map(|issue| issue.reason) {
            if let Ok(reason) = QueryIssueReason::try_from(reason) {
                self.ledger.issue(&self.primaries[shard], reason);
            }
        }
        let mut state = self.state();
        if let Some(below) = coverage {
            state.relay_timed_out[shard] |= below.timed_out;
            state.below[shard] = Some(below);
        }
        state.relayed[shard].extend(issues.into_iter().map(|issue| QueryIssue {
            shard: Some(shard as u32),
            ..issue
        }));
        Ok(())
    }

    /// Refuse a later stage that needs rows whose shard stopped answering:
    /// the stage cannot be served for them, and serving it for the rest
    /// would present those rows as if it had been.
    pub(crate) fn refuse_retained(&self, ids: &[u64], stage: &str) -> Result<(), Status> {
        let state = self.state();
        match ids.iter().find(|id| state.retained.contains_key(id)) {
            None => Ok(()),
            Some(id) => Err(kept_row_needs(stage, *id)),
        }
    }

    /// Take out of `ids` the rows kept from shards that stopped answering,
    /// and return each with the identity it arrived with. A kept row that
    /// arrived without one cannot be presented: its shard is the only one
    /// that knows it.
    pub(crate) fn kept_identities(
        &self,
        ids: &mut Vec<u64>,
    ) -> Result<HashMap<u64, Option<DocumentIdentity>>, Status> {
        let state = self.state();
        let mut kept = HashMap::new();
        for id in ids.iter() {
            match state.retained.get(id) {
                None => {}
                Some(None) => return Err(kept_row_needs("document identity", *id)),
                Some(Some(identity)) => {
                    kept.insert(*id, identity.clone());
                }
            }
        }
        ids.retain(|id| !kept.contains_key(id));
        Ok(kept)
    }

    /// Fail a request no shard answered: an answer needs at least one
    /// planned shard that completed, or rows kept from one that did not.
    /// The failure is a timeout when every shard timed out.
    pub(crate) fn require_an_answer(&self) -> Result<(), Status> {
        let state = self.state();
        let planned = state
            .shards
            .iter()
            .filter(|shard| **shard != Coverage::Unplanned);
        let (planned, missing) = planned.fold((0, 0), |(planned, missing), shard| {
            (
                planned + 1,
                missing + usize::from(*shard == Coverage::Missing),
            )
        });
        if planned == 0 || missing < planned {
            return Ok(());
        }
        let issues: Vec<QueryIssue> = state.all_issues().collect();
        Err(no_shard_answered(planned, &issues))
    }

    /// Whether every planned shard, and every shard below a relay,
    /// answered in full so far.
    pub(crate) fn whole(&self) -> bool {
        let coverage = self.outcome().coverage;
        coverage.shards_partial == 0 && coverage.shards_missing == 0
    }

    /// The status, coverage and issues as they stand.
    pub(crate) fn outcome(&self) -> QueryOutcome {
        // A shard with no coverage of its own, a lost one among them, counts
        // as the leaf shards its target last reported: one for a node.
        let leaves = self.ledger.leaves(&self.primaries);
        let state = self.state();
        let stage_timed_out = |issue: &QueryIssue| issue.reason == StageTimeout as i32;
        let mut coverage = QueryCoverage {
            timed_out: state.timed_out
                || state.relay_timed_out.contains(&true)
                || state.issues.iter().any(stage_timed_out),
            ..Default::default()
        };
        for (shard, leaves) in leaves.into_iter().enumerate() {
            let Some(shard) = state.coverage_of(shard, leaves) else {
                continue;
            };
            coverage.shards_planned = coverage.shards_planned.saturating_add(shard.shards_planned);
            coverage.shards_complete = coverage
                .shards_complete
                .saturating_add(shard.shards_complete);
            coverage.shards_partial = coverage.shards_partial.saturating_add(shard.shards_partial);
            coverage.shards_missing = coverage.shards_missing.saturating_add(shard.shards_missing);
        }
        // Shards answer in whatever order the network delivers; the answer
        // lists them by shard, with the issues of a whole stage last.
        let mut issues: Vec<QueryIssue> = state.all_issues().collect();
        issues.sort_by_key(|issue| (issue.shard.is_none(), issue.shard, issue.stage));
        let mut shard_stats = state.stats.clone();
        shard_stats.sort_by_key(|stats| (stats.shard, stats.stage));
        QueryOutcome {
            status: if issues.is_empty() {
                QueryStatus::Success
            } else {
                QueryStatus::Warn
            },
            coverage,
            issues,
            shard_stats,
        }
    }
}

mod coming_back;
#[cfg(test)]
mod coverage_tests;
mod left_out;
mod lexical_basis;
mod stages;

#[cfg(test)]
#[path = "request_scope_tests.rs"]
mod tests;
