//! When a seal that failed is tried again.

use std::sync::Mutex;
use std::time::{Duration, Instant};

/// When a full tail is tried again after a seal that failed: after one second, and then
/// after twice as long each time, up to half a minute.
#[derive(Default)]
pub(in crate::node) struct Retry(Mutex<Option<(Instant, Duration)>>);

impl Retry {
    pub(super) fn is_due(&self) -> bool {
        let failed = self.0.lock().expect("seal retry lock");
        failed.is_none_or(|(at, wait)| at.elapsed() >= wait)
    }

    pub(super) fn note(&self, has_sealed: bool) {
        let mut failed = self.0.lock().expect("seal retry lock");
        let wait = failed.map_or(Duration::from_secs(1), |(_, wait)| wait * 2);
        *failed = (!has_sealed).then(|| (Instant::now(), wait.min(Duration::from_secs(30))));
    }
}
