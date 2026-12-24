//! The claim, the lease and the hand-over of a topology write freeze.

use super::*;

/// The claim on the one topology cutover a coordinator allows at a time.
/// Dropping it gives the claim up, so a freeze that ends early for any
/// reason, its caller going away included, leaves no cutover pending.
pub(in crate::coordinator) struct PendingCutover(Arc<std::sync::atomic::AtomicBool>);

impl PendingCutover {
    /// Claim the cutover `pending` stands for, or `None` when it is taken.
    pub(in crate::coordinator) fn claim(
        pending: &Arc<std::sync::atomic::AtomicBool>,
    ) -> Option<Self> {
        pending
            .compare_exchange(false, true, AtomicOrdering::AcqRel, AtomicOrdering::Acquire)
            .is_ok()
            .then(|| Self(Arc::clone(pending)))
    }
}

impl Drop for PendingCutover {
    fn drop(&mut self) {
        self.0.store(false, AtomicOrdering::Release);
    }
}

/// A granted write freeze: routed writes wait, and no other topology change
/// starts, until its owner publishes or aborts and the lease is dropped.
pub(in crate::coordinator) struct CutoverLease {
    pub(in crate::coordinator) token: u64,
    _writes: tokio::sync::OwnedRwLockWriteGuard<()>,
    _pending: PendingCutover,
}

/// A freeze that is in force while its caller does not have the token yet.
/// It owns its lease, so dropping it unfreezes everything. Handed over, the
/// lease moves to the coordinator and only its token ends it.
pub(crate) struct UnansweredFreeze {
    held: Arc<Mutex<Option<CutoverLease>>>,
    topology_generation: u64,
    lease: CutoverLease,
}

impl UnansweredFreeze {
    /// Grant a freeze of `topology_generation` that will be kept in `held`.
    pub(in crate::coordinator) fn grant(
        held: &Arc<Mutex<Option<CutoverLease>>>,
        topology_generation: u64,
        writes: tokio::sync::OwnedRwLockWriteGuard<()>,
        pending: PendingCutover,
    ) -> Self {
        Self {
            held: Arc::clone(held),
            topology_generation,
            lease: CutoverLease {
                token: floor_token(),
                _writes: writes,
                _pending: pending,
            },
        }
    }

    /// The answer for the caller. Call it only once nothing can withhold
    /// that answer any more.
    pub(crate) fn hand_over(self) -> Response<FreezeTopologyWritesResponse> {
        let answer = FreezeTopologyWritesResponse {
            topology_generation: self.topology_generation,
            cutover_token: self.lease.token,
        };
        *self.held.lock().expect("cutover guard mutex poisoned") = Some(self.lease);
        Response::new(answer)
    }
}
