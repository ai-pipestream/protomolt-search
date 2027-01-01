//! The publication of a segment set that failed while its list was written: the
//! disk can have the old list or the new one.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard};

use super::SegmentSetManifest;

/// Who publishes holds the lock while the disk takes the list, so nobody may wait
/// for it with the lock of a shard: [`Self::is_uncertain`] doesn't.
#[derive(Default)]
pub(super) struct PendingPublication {
    /// The list of a publication that failed, which only the same one may follow.
    manifest: Mutex<Option<SegmentSetManifest>>,
    /// Whether there is one.
    uncertain: AtomicBool,
}

impl PendingPublication {
    pub(super) fn lock(&self) -> Result<Held<'_>, String> {
        let manifest = self.manifest.lock();
        Ok(Held {
            manifest: manifest.map_err(|_| "segment publication lock poisoned")?,
            uncertain: &self.uncertain,
        })
    }

    /// Whether a publication has failed, and none has gone through since. One that is
    /// under way says nothing yet: the set before it is served until its list is on disk.
    pub(super) fn is_uncertain(&self) -> bool {
        self.uncertain.load(Ordering::Acquire) || self.manifest.is_poisoned()
    }
}

/// The right to publish, and the publication that failed before.
pub(super) struct Held<'a> {
    manifest: MutexGuard<'a, Option<SegmentSetManifest>>,
    uncertain: &'a AtomicBool,
}

impl Held<'_> {
    pub(super) fn manifest(&self) -> Option<&SegmentSetManifest> {
        self.manifest.as_ref()
    }

    /// The disk reported an error while it took `manifest`.
    pub(super) fn failed(&mut self, manifest: &SegmentSetManifest) {
        *self.manifest = Some(manifest.clone());
        self.uncertain.store(true, Ordering::Release);
    }

    /// A list is on disk as a whole.
    pub(super) fn went_through(&mut self) {
        *self.manifest = None;
        self.uncertain.store(false, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The answer never waits for who publishes: every question here is asked while
    /// the same thread holds the lock, or after one that panicked with it.
    #[test]
    fn only_a_publication_that_failed_is_uncertain_until_one_goes_through() {
        let pending = PendingPublication::default();
        let list = SegmentSetManifest::default();
        let mut under_way = pending.lock().unwrap();
        assert!(!pending.is_uncertain());
        under_way.failed(&list);
        assert!(pending.is_uncertain());
        drop(under_way);
        assert!(pending.is_uncertain());

        let mut again = pending.lock().unwrap();
        assert_eq!(again.manifest(), Some(&list));
        assert!(pending.is_uncertain(), "tried again, and not through yet");
        again.went_through();
        assert!(!pending.is_uncertain());
        drop(again);
        assert!(pending.lock().unwrap().manifest().is_none());

        let publish = || {
            let _under_way = pending.lock().unwrap();
            panic!("while the disk takes the list");
        };
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(publish)).unwrap_err();
        assert!(pending.is_uncertain());
        assert!(pending.lock().is_err());
    }
}
