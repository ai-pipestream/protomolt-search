//! A fault-injection clock for admission leases: frozen when armed, and
//! moved only by the test, so a test can order events against a lease
//! without depending on how fast the host runs.
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime};

/// Armed on a Raft host with `arm_lease_clock`: every lease the host grants
/// from then on is anchored on, and judged against, this clock instead of
/// the real one. It stands still until [`advance`](Self::advance).
#[derive(Debug)]
pub struct LeaseClock {
    base: Instant,
    base_wall: SystemTime,
    offset: Mutex<Duration>,
}

impl LeaseClock {
    #[cfg(feature = "raft")]
    pub(crate) fn frozen() -> Self {
        Self {
            base: Instant::now(),
            base_wall: SystemTime::now(),
            offset: Mutex::new(Duration::ZERO),
        }
    }

    /// Move the clock forward. Leases anchored before the move age by it;
    /// leases anchored after it start fresh.
    pub fn advance(&self, by: Duration) {
        let mut offset = self.offset.lock().unwrap_or_else(|e| e.into_inner());
        *offset = offset
            .checked_add(by)
            .expect("fault injection: the lease clock overflowed");
    }

    /// The clock's instant on the monotonic and on the wall scale.
    pub(crate) fn now(&self) -> (Instant, SystemTime) {
        let offset = *self.offset.lock().unwrap_or_else(|e| e.into_inner());
        (self.base + offset, self.base_wall + offset)
    }
}
