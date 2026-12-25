//! Per-thread event counts of a graph walk, for measuring where a walk's
//! time goes. Counting is compiled in only with the `walk-counters`
//! feature; without it [`count`] is empty and [`take`] returns zeros.

/// The events counted, in the order [`take`] returns them.
pub const NAMES: [&str; 20] = [
    "hops",
    "pops",
    "gate skips",
    "links read",
    "rows scored",
    "frontier pushes",
    "floor prunes at offer",
    "beam admits",
    "hook rows",
    "exact rescores",
    "rows held",
    "flushes",
    "clamp offers",
    "clamp rebuild rows",
    "clamp recount rows",
    "control polls",
    "share rows kept",
    "share walk ns",
    "share settle ns",
    "widen ns",
];

pub(crate) const HOPS: usize = 0;
pub(crate) const POPS: usize = 1;
pub(crate) const GATE_SKIPS: usize = 2;
pub(crate) const LINKS: usize = 3;
pub(crate) const SCORED: usize = 4;
pub(crate) const PUSHES: usize = 5;
pub(crate) const OFFER_PRUNES: usize = 6;
pub(crate) const ADMITS: usize = 7;
pub(crate) const HOOK_ROWS: usize = 8;
pub(crate) const RESCORES: usize = 9;
pub(crate) const HELD: usize = 10;
pub(crate) const FLUSHES: usize = 11;
pub(crate) const CLAMP_OFFERS: usize = 12;
pub(crate) const CLAMP_REBUILD: usize = 13;
pub(crate) const CLAMP_RECOUNT: usize = 14;
pub(crate) const POLLS: usize = 15;
pub(crate) const SHARE_ROWS: usize = 16;
pub(crate) const SHARE_WALK_NS: usize = 17;
pub(crate) const SHARE_SETTLE_NS: usize = 18;
pub(crate) const WIDEN_NS: usize = 19;

/// A stretch of a walk being timed; empty without the feature.
pub(crate) struct Timer {
    #[cfg(feature = "walk-counters")]
    started: std::time::Instant,
}

impl Timer {
    #[inline(always)]
    pub(crate) fn start() -> Self {
        Self {
            #[cfg(feature = "walk-counters")]
            started: std::time::Instant::now(),
        }
    }

    /// Add the nanoseconds since [`Self::start`] to `event`.
    #[inline(always)]
    #[allow(unused_variables)]
    pub(crate) fn stop(self, event: usize) {
        #[cfg(feature = "walk-counters")]
        count(event, self.started.elapsed().as_nanos() as u64);
    }
}

#[cfg(feature = "walk-counters")]
thread_local! {
    static COUNTS: std::cell::RefCell<[u64; NAMES.len()]> =
        const { std::cell::RefCell::new([0; NAMES.len()]) };
}

/// Add `n` to event `event` on this thread.
#[inline(always)]
#[allow(unused_variables)]
pub(crate) fn count(event: usize, n: u64) {
    #[cfg(feature = "walk-counters")]
    COUNTS.with(|c| c.borrow_mut()[event] += n);
}

/// This thread's counts since the last call, and reset them.
pub fn take() -> [u64; NAMES.len()] {
    #[cfg(feature = "walk-counters")]
    return COUNTS.with(|c| std::mem::take(&mut *c.borrow_mut()));
    #[cfg(not(feature = "walk-counters"))]
    [0; NAMES.len()]
}
