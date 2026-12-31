//! The clock of the leases.

use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// It begins with the time of day and goes on by itself. Somebody can set the
/// host's clock, and a lease that ends early with that would give the shards of a
/// node away while it takes writes for them.
pub(super) struct Clock {
    began_ms: u64,
    began: Instant,
    /// The time of a test's clock, which goes on only by [`Self::let_pass`].
    #[cfg(test)]
    stands_at_ms: Option<std::sync::atomic::AtomicU64>,
}

impl Clock {
    pub(super) fn begin() -> Self {
        Clock {
            began_ms: time_of_day_ms(),
            began: Instant::now(),
            #[cfg(test)]
            stands_at_ms: None,
        }
    }

    pub(super) fn now_ms(&self) -> u64 {
        #[cfg(test)]
        if let Some(stands_at_ms) = &self.stands_at_ms {
            return stands_at_ms.load(std::sync::atomic::Ordering::SeqCst);
        }
        self.began_ms + self.began.elapsed().as_millis() as u64
    }

    /// One that shows the time of this one and stands still.
    #[cfg(test)]
    pub(super) fn stopped(&self) -> Self {
        Clock {
            stands_at_ms: Some(self.now_ms().into()),
            ..Self::begin()
        }
    }

    #[cfg(test)]
    pub(super) fn let_pass(&self, ms: u64) {
        let order = std::sync::atomic::Ordering::SeqCst;
        let clock = self.stands_at_ms.as_ref().expect("a still clock");
        clock.fetch_add(ms, order);
    }
}

pub(super) fn time_of_day_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::Clock;

    /// Somebody sets the host's clock while the plane runs. Its own began long before
    /// that time of day, and goes on from there.
    #[test]
    fn the_clock_goes_on_from_where_it_began_whatever_the_time_of_day() {
        const HOUR_MS: u64 = 3_600_000;
        let clock = Clock {
            began_ms: HOUR_MS,
            ..Clock::begin()
        };
        let now = clock.now_ms();
        assert!((HOUR_MS..2 * HOUR_MS).contains(&now), "{now}");
        assert!(clock.now_ms() >= now);
    }
}
