//! Which copies of the shards failed a request, and the scope of the request's
//! second run, which reads their other copies.

use tonic::{Code, Status};

use super::{Coverage, RequestScope, ScopeState};
use crate::coordinator::is_stale_stats;
use crate::pb::{QueryIssue, QueryIssueReason, QueryStage};
use crate::query_status::{
    copy_with_shards_left, is_of_both_copies, is_shard_loss, lacks_a_child_status,
    replica_may_answer, shard_reason, shards_left, ShardCopy,
};

/// The copies of the shards that failed a run of the request.
#[derive(Clone, Default)]
pub(super) struct CopiesRead {
    failed: Vec<FailedCopy>,
    /// The shards the run could not go on without when their copy failed.
    needed: Vec<(usize, Status)>,
    /// The run ended because a copy refused of which the other one has a part.
    refused_beside_a_part: bool,
}

#[derive(Clone)]
struct FailedCopy {
    shard: usize,
    address: String,
    error: Status,
    part: Part,
}

/// Whether an answer has the shards that a relay has left. Of two relays with as many
/// left, the later one here is taken.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Part {
    InNone,
    OfAnEarlierRun,
    OfThisRun,
}

impl CopiesRead {
    /// Whether every copy asked so far answered in full.
    pub(super) fn none_failed(&self) -> bool {
        self.failed.is_empty() && self.needed.is_empty() && !self.refused_beside_a_part
    }

    /// The copy of `shard` at `address`, which was asked, failed with `error`. One
    /// that refused the request did not fail: its other copy has nothing to add.
    pub(super) fn failed(&mut self, shard: usize, address: &str, error: &Status) {
        if replica_may_answer(error) {
            self.note(shard, address, error.clone(), Part::InNone);
        }
    }

    /// The copies of `silent` failed as well, each with its error.
    fn also_failed(&mut self, silent: &[(usize, String, Status)]) {
        for (shard, address, error) in silent {
            self.failed(*shard, address, error);
        }
    }

    /// The copy of `shard` at `address` answered without shards below it, as `error`
    /// tells.
    pub(super) fn gave_a_part(&mut self, shard: usize, address: &str, error: Status) {
        self.note(shard, address, error, Part::OfThisRun);
    }

    /// The run goes on without `shard`, also without a part that a copy gave before.
    pub(super) fn lost(&mut self, shard: usize) {
        self.gave_none(|of| of == shard);
    }

    /// No answer has the parts that this run got of `shards`.
    fn gave_none(&mut self, shards: impl Fn(usize) -> bool) {
        let of_shards = self.failed.iter_mut().filter(|copy| shards(copy.shard));
        let given = of_shards.filter(|copy| copy.part == Part::OfThisRun);
        given.for_each(|copy| copy.part = Part::InNone);
    }

    fn note(&mut self, shard: usize, address: &str, error: Status, part: Part) {
        // What both copies say now counts for more than what one of them gave before.
        if is_of_both_copies(&error) {
            self.failed.retain(|copy| copy.shard != shard);
        }
        if !self.has_failed(shard, address) {
            self.failed.push(FailedCopy {
                shard,
                address: address.to_string(),
                error,
                part,
            });
        }
    }

    /// As [`Self::failed`], for a shard whose failure ends the run.
    pub(super) fn ended_by(&mut self, shard: usize, address: &str, error: &Status) {
        if replica_may_answer(error) {
            self.failed(shard, address, error);
            self.needed.push((shard, error.clone()));
        } else if is_in_another_state(error) && self.has_a_part(shard, error) {
            // The two copies of a relay need not have the same rows, and one that
            // lacks some may refuse where the other could answer for a part.
            self.note(shard, address, error.clone(), Part::InNone);
            self.needed.push((shard, error.clone()));
            self.refused_beside_a_part = true;
            // No answer comes of this run, so none has the parts that its scan brought.
            self.gave_none(|_| true);
        }
    }

    /// As [`Self::ended_by`], when a row kept from `shard` ends the run and no call did.
    pub(super) fn ended_without_a_call(&mut self, shard: usize, error: &Status) {
        self.needed.push((shard, error.clone()));
    }

    /// Whether a copy of `shard` said that it has shards left, in `error` or before.
    fn has_a_part(&self, shard: usize, error: &Status) -> bool {
        let of_shard = self.failed.iter().filter(|copy| copy.shard == shard);
        let mut errors = of_shard.map(|copy| &copy.error).chain([error]);
        errors.any(|error| shards_left(error) > 0 || copy_with_shards_left(error).is_some())
    }

    /// The shards whose failure ended the run, each with its error.
    pub(super) fn ended_the_run(&self) -> impl Iterator<Item = (usize, &Status)> {
        self.needed.iter().map(|(shard, error)| (*shard, error))
    }

    /// The run is dropped and another begins on the same copies.
    pub(super) fn forget_run(&mut self) {
        self.needed.clear();
        self.refused_beside_a_part = false;
    }

    /// The copy of `shard` that can answer for more of the shards below it than the other,
    /// of those that failed because they lack some, and which answer has that part.
    fn with_shards_left<'a>(
        &'a self,
        shard: usize,
        [primary, replica]: [&'a String; 2],
    ) -> Option<(&'a String, Part)> {
        let of_shard = self.failed.iter().filter(|copy| copy.shard == shard);
        let left = of_shard.filter_map(|copy| match copy_with_shards_left(&copy.error) {
            Some((ShardCopy::Primary, left)) => Some((left, primary, Part::InNone)),
            Some((ShardCopy::Replica, left)) => Some((left, replica, Part::InNone)),
            None => Some((shards_left(&copy.error), &copy.address, copy.part))
                .filter(|(left, ..)| *left > 0),
        });
        // Of equals with the same part the first that failed.
        left.reduce(|best, other| {
            if (other.0, other.2) > (best.0, best.2) {
                other
            } else {
                best
            }
        })
        .map(|(_, address, part)| (address, part))
    }

    fn has_failed(&self, shard: usize, address: &str) -> bool {
        let mut failed = self.failed.iter().filter(|copy| copy.shard == shard);
        failed.any(|copy| copy.address == address || is_of_both_copies(&copy.error))
    }
}

impl ScopeState {
    /// The copy of `shard` at `address` answered. When that was without shards below it,
    /// the other copy may have them.
    pub(super) fn note_a_part(&mut self, shard: usize, address: &str) {
        let Some(lost) = self.loss_below(shard) else {
            return;
        };
        let left = self.below[shard].map_or(0, |below| below.shards_complete);
        // It waited for a silent one: the other copy has no time to do so too.
        let error = match lost.reason() {
            QueryIssueReason::ShardTimeout => Status::deadline_exceeded(&lost.detail),
            _ => Status::unavailable(&lost.detail),
        };
        let error = lacks_a_child_status(error, left);
        self.copies.gave_a_part(shard, address, error);
    }
}

/// Whether a copy refused with `error` because of the state it is in, not of the request
/// or of a version that has moved on.
fn is_in_another_state(error: &Status) -> bool {
    let refused = error.code() == Code::FailedPrecondition && !is_stale_stats(error);
    refused || crate::rows_coming_back::is_refusal(error)
}

/// A shard to read at another copy than the one that failed.
pub(in crate::coordinator) struct OtherCopy {
    pub(in crate::coordinator) shard: usize,
    /// The copy to read.
    pub(in crate::coordinator) address: String,
    /// It is asked for a whole answer, since the copy that failed could give a part.
    pub(in crate::coordinator) whole: bool,
    /// The copy that failed could give a part, for a run after this one.
    pub(in crate::coordinator) beside_a_part: bool,
    /// Which answer has all that this copy can give.
    part: Part,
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
    /// The copy of `shard` at `address`, which was asked, failed with `error`, whatever
    /// the request then does about it.
    pub(in crate::coordinator) fn copy_failed(&self, shard: usize, address: &str, error: &Status) {
        let silent = self.silent_with(error);
        let mut state = self.state();
        state.copies.failed(shard, address, error);
        state.copies.also_failed(&silent);
    }

    /// Note each copy that answered without shards below it, of those asked at `asked`.
    pub(in crate::coordinator) fn gave_parts(&self, asked: &[String]) {
        let mut state = self.state();
        for (shard, address) in asked.iter().enumerate() {
            state.note_a_part(shard, address);
        }
    }

    /// Whether the request waited for the copy of `shard` at `address` in vain.
    pub(in crate::coordinator) fn waited_for(&self, shard: usize, address: &str) -> bool {
        let late = |copy: &FailedCopy| copy.error.code() == Code::DeadlineExceeded;
        let state = self.state();
        let mut at = state.copies.failed.iter().filter(|it| it.shard == shard);
        at.any(|it| it.address == address && late(it))
    }

    /// Whether the copy of `shard` at `address` gave nothing in the time it had. A relay
    /// that answered without a silent node below it gave the rest, and can do so again.
    pub(in crate::coordinator) fn gave_nothing_in_time(&self, shard: usize, address: &str) -> bool {
        let late = |copy: &FailedCopy| copy.error.code() == Code::DeadlineExceeded;
        let state = self.state();
        let mut at = state.copies.failed.iter().filter(|it| it.shard == shard);
        at.any(|it| it.address == address && late(it) && it.part == Part::InNone)
    }

    /// Mark the health of a shard whose failure at `address` fails the request. Nothing
    /// of the request changes: no answer goes on without the shard. A request with no
    /// limit but its caller's deadline says nothing about a shard when that ends it.
    pub(crate) fn failed(&self, shard: usize, address: &str, error: &Status) {
        let silent = self.silent_with(error);
        let mut state = self.state();
        state.copies.ended_by(shard, address, error);
        state.copies.also_failed(&silent);
        drop(state);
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

    /// The shards whose failure ended the request, when it wanted a whole answer.
    pub(in crate::coordinator) fn failed_a_whole_answer(&self) -> Vec<usize> {
        match self.policy.allow_partial {
            true => Vec::new(),
            false => self.state().copies.ended_the_run().map(|it| it.0).collect(),
        }
    }

    /// Whether a copy ended this run by refusing it, and the other one has a part.
    pub(in crate::coordinator) fn refused_beside_a_part(&self) -> bool {
        self.state().copies.refused_beside_a_part
    }

    /// `shard` failed a call to `address` whose answer the request does without. That
    /// ends no run, so it does not stand in the way of another one either.
    pub(in crate::coordinator) fn did_without(&self, shard: usize, address: &str, error: &Status) {
        self.state().copies.failed(shard, address, error);
        self.mark_health(shard, error);
    }

    /// The copies that a second run reads, when it may have what this one lacked. `ended`
    /// says that a copy's error ended this run, and `replicas` names each shard's replica.
    ///
    /// Calls that nobody awaits any more still note their failures, so all of this is
    /// read at one moment: a shard that fails after it says nothing about this run.
    pub(in crate::coordinator) fn to_read_instead(
        &self,
        replicas: &[Option<String>],
        ended: bool,
    ) -> Option<Vec<OtherCopy>> {
        let state = self.state();
        let others = self.other_copies(&state, replicas);
        self.gains_from(&state, &others, ended).then_some(others)
    }

    /// The shards of which one copy failed this request and the other did not, or could
    /// answer for a part of them if it were asked for that.
    fn other_copies(&self, state: &ScopeState, replicas: &[Option<String>]) -> Vec<OtherCopy> {
        let copies = &state.copies;
        let mut others: Vec<OtherCopy> = Vec::new();
        for failed in &copies.failed {
            let shard = failed.shard;
            if others.iter().any(|other| other.shard == shard) {
                continue;
            }
            let Some(replica) = replicas.get(shard).and_then(Option::as_ref) else {
                continue;
            };
            let primary = &self.primaries[shard];
            let mut both = [replica, primary].into_iter();
            let untried = both.find(|copy| !copies.has_failed(shard, copy));
            let untried = untried.map(|copy| (copy, Part::InNone));
            // When no copy is left, a relay that could give a part is asked for that.
            // A route that needs every row has no use for one.
            let may = self.policy.allow_partial && !state.every_row_needed;
            let beside_a_part = untried.is_some() && may && shards_left(&failed.error) > 0;
            let short = || copies.with_shards_left(shard, [primary, replica]);
            // A relay that waited for a silent node has left no time to wait for it at
            // the other copy too, and then to ask for a part.
            let in_time = failed.error.code() != Code::DeadlineExceeded;
            if let Some((address, part)) = untried.or_else(|| short().filter(|_| may)) {
                others.push(OtherCopy {
                    shard,
                    address: address.clone(),
                    whole: beside_a_part && in_time,
                    beside_a_part,
                    part,
                    failed: failed.address.clone(),
                    error: failed.error.clone(),
                });
            }
        }
        // The better copy of one shard alone is in the answer already. The better ones
        // of several may be in no answer together.
        match &others[..] {
            [only] if only.part != Part::InNone => Vec::new(),
            _ => others,
        }
    }

    /// Whether a second run that reads `others` may have what this one lacked: a
    /// shard it went on without or, when a copy's error `ended` it, every shard whose
    /// failure did. One of those is enough where a partial answer will do, since the
    /// second run may go on without the rest. A relay that answered without a node
    /// below it lacks something too. A copy that answered already in this run adds
    /// nothing.
    fn gains_from(&self, state: &ScopeState, others: &[OtherCopy], ended: bool) -> bool {
        let is_lost =
            |shard: usize| matches!(state.shards[shard], Coverage::Partial | Coverage::Missing);
        let has_other = |shard: usize| others.iter().any(|other| other.shard == shard);
        let needed = state.copies.ended_the_run().map(|it| it.0);
        let mut needed = needed.filter(|shard| !is_lost(*shard)).peekable();
        match ended && needed.peek().is_some() {
            true if self.policy.allow_partial => needed.any(has_other),
            true => needed.all(has_other),
            false => others.iter().any(|other| {
                let short = is_lost(other.shard) || state.loss_below(other.shard).is_some();
                short && other.part != Part::OfThisRun
            }),
        }
    }

    /// The scope of this request's next run, which reads `others`. It has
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
        // Shards that an earlier run moved to their other copy stay there.
        let moved = first.issues.iter().filter(|issue| {
            let told = [
                QueryIssueReason::StartedOver,
                QueryIssueReason::ReplicaFailover,
            ];
            let again = |other: &OtherCopy| issue.shard == Some(other.shard as u32);
            told.contains(&issue.reason()) && !others.iter().any(again)
        });
        state.issues.extend(moved.cloned());
        // When these copies fail as well, the one that has more is asked for a part.
        let known = first.copies.failed.iter().filter(|copy| {
            let asked = |other: &OtherCopy| other.beside_a_part && other.shard == copy.shard;
            others.iter().any(asked)
        });
        state.copies.failed = known.cloned().collect();
        let known = state.copies.failed.iter_mut();
        let given = known.filter(|copy| copy.part == Part::OfThisRun);
        given.for_each(|copy| copy.part = Part::OfAnEarlierRun);
        drop(first);
        state.issues.extend(others.iter().map(OtherCopy::issue));
        let mut copied = self.copied.clone();
        for other in others {
            copied[other.shard] = other.whole;
        }
        let scope = Self {
            policy: self.policy,
            fanout_deadline: self.fanout_deadline,
            query_deadline: self.query_deadline,
            primaries: self.primaries.clone(),
            copied,
            ledger: std::sync::Arc::clone(&self.ledger),
            state: std::sync::Mutex::new(state),
            awaited: std::sync::Mutex::default(),
            results: std::sync::Mutex::default(),
        };
        for other in others {
            let primary = &self.primaries[other.shard];
            if other.failed == *primary && other.address != *primary {
                scope.failover(other.shard, QueryStage::Admission, &other.error);
            }
        }
        scope
    }
}
