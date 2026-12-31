//! Shards that failed a request once its rows were merged, and the scope of the run
//! that does without them.

use std::collections::BTreeMap;

use tonic::Status;

use super::{Coverage, RequestScope, ScopeState};
use crate::pb::{QueryIssue, QueryStage};
use crate::query_status::{is_shard_loss, kept_row_needs, may_degrade, shard_reason, shards_left};

/// What another run does about the shards whose failure ended this one.
pub(in crate::coordinator) struct LateLosses {
    /// The shards it leaves out.
    dropped: Vec<(usize, Status)>,
    /// The relays it asks once more, since each has shards left. Asked first, a relay
    /// goes on without the node it lost.
    asked_again: Vec<usize>,
}

impl LateLosses {
    /// Every shard whose failure ended the run.
    pub(in crate::coordinator) fn shards(&self) -> impl Iterator<Item = usize> + '_ {
        let dropped = self.dropped.iter().map(|(shard, _)| *shard);
        dropped.chain(self.asked_again.iter().copied())
    }
}

impl RequestScope {
    /// The shards that ended this run after its rows were merged, when the request takes
    /// an answer without them and another shard still stands. None for a route that
    /// needs every shard. `relays` remembers how many shards each relay had left when it was
    /// asked again. One that has no fewer now lost a node that answers first reads and
    /// nothing else, so it is left out as a whole.
    ///
    /// Read at one moment, as [`Self::to_read_instead`] is.
    pub(in crate::coordinator) fn lost_late(
        &self,
        relays: &mut BTreeMap<usize, u32>,
    ) -> Option<LateLosses> {
        let state = self.state();
        if !self.policy.allow_partial || state.every_row_needed {
            return None;
        }
        let mut late = LateLosses {
            dropped: Vec::new(),
            asked_again: Vec::new(),
        };
        for (shard, error) in state.copies.ended_the_run() {
            let known =
                state.shards[shard] == Coverage::Missing || late.shards().any(|it| it == shard);
            if known {
                continue;
            }
            if !may_degrade(shard_reason(error)) {
                return None;
            }
            let has = shards_left(error);
            if has > 0 && relays.get(&shard).is_none_or(|before| has < *before) {
                relays.insert(shard, has);
                late.asked_again.push(shard);
            } else {
                late.dropped.push((shard, error.clone()));
            }
        }
        let gone = |shard: usize| {
            state.shards[shard] == Coverage::Missing || late.dropped.iter().any(|it| it.0 == shard)
        };
        let found = late.shards().next().is_some();
        (found && !(0..state.shards.len()).all(gone)).then_some(late)
    }

    /// The scope of this request's next run, which does without what is `late`. It
    /// starts from nothing, in what is left of the request's time.
    pub(in crate::coordinator) fn started_over_without(&self, late: &LateLosses) -> Self {
        let mut state = self.state();
        for (shard, error) in &late.dropped {
            state.leave_out(*shard, &self.primaries[*shard], error);
        }
        drop(state);
        let mut next = self.started_over(&[]);
        for shard in &late.asked_again {
            next.copied[*shard] = false;
        }
        next
    }
}

impl ScopeState {
    /// A stage needs more of `id`, a row kept from a shard that stopped answering. Another
    /// run without the shards whose rows were kept needs nothing of them.
    pub(super) fn ended_by_kept_row(&mut self, stage: &str, id: u64) -> Status {
        let error = kept_row_needs(stage, id);
        for (shard, coverage) in self.shards.iter().enumerate() {
            if *coverage == Coverage::Partial {
                self.copies.ended_without_a_call(shard, &error);
            }
        }
        error
    }

    /// The answer has nothing of `shard`, whose health is marked already.
    fn leave_out(&mut self, shard: usize, target: &str, error: &Status) {
        self.shards[shard] = Coverage::Missing;
        // Rows kept from a shard came with a loss that says more.
        let lost = |issue: &QueryIssue| issue.shard == Some(shard as u32) && is_shard_loss(issue);
        if self.issues.iter().any(lost) {
            return;
        }
        self.issues.push(QueryIssue {
            reason: shard_reason(error) as i32,
            stage: QueryStage::Unspecified as i32,
            shard: Some(shard as u32),
            target: target.to_string(),
            detail: error.message().to_string(),
            rows_retained: 0,
        });
    }
}
