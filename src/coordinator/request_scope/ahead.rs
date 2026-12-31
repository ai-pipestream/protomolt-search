//! The scope of a run that starts before the request has heard where its shards are.

use super::*;

impl RequestScope {
    /// The record of a run beside this one, on the same clock. It counts for the
    /// request only once [`Self::take_over`] has taken it.
    pub(in crate::coordinator) fn run_ahead(&self) -> Self {
        Self {
            policy: self.policy,
            fanout_deadline: self.fanout_deadline,
            query_deadline: self.query_deadline,
            primaries: self.primaries.clone(),
            copied: self.copied.clone(),
            ledger: Arc::clone(&self.ledger),
            state: Mutex::new(ScopeState::new(&self.primaries)),
            awaited: Mutex::default(),
            results: Mutex::default(),
        }
    }

    /// Whether nothing went wrong in this request so far, and no shard told of
    /// anything it lacks.
    pub(in crate::coordinator) fn untroubled(&self) -> bool {
        let state = self.state();
        let sound = |shard: &Coverage| matches!(shard, Coverage::Unplanned | Coverage::Complete);
        state.all_issues().next().is_none()
            && state.shards.iter().all(sound)
            && state.copies.none_failed()
    }

    /// Make the record of `run` that of this request, which was
    /// [`Self::untroubled`]. `run` keeps its own for those who still read it.
    pub(in crate::coordinator) fn take_over(&self, run: &Self) {
        let state = run.state().clone();
        *self.state() = state;
        let held = std::mem::take(&mut *run.results.lock().expect("request scope poisoned"));
        let mut results = self.results.lock().expect("request scope poisoned");
        results.extend(held);
    }
}
