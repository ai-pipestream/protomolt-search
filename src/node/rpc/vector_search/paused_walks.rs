//! The paused walks of a shard service: the memory they are counted with,
//! and how long the node keeps the images they go on over.

use std::sync::atomic::AtomicUsize;
use std::sync::Weak;

use tokio::sync::watch;

use crate::node::*;
use crate::segments::OpenedSegmentSet;

#[cfg(test)]
#[path = "stream_widen_budget_tests.rs"]
mod budget_tests;

/// The memory paused walks may hold together, and what they hold now.
pub(in crate::node) struct WalkBytes {
    most: usize,
    held: AtomicUsize,
}

impl WalkBytes {
    pub(in crate::node) fn new(most: usize) -> Arc<Self> {
        Arc::new(Self {
            most,
            held: AtomicUsize::new(0),
        })
    }

    /// The [`PAUSED_WALK_BYTES`] every shard service of this process shares.
    pub(in crate::node) fn of_process() -> Arc<Self> {
        static PROCESS: std::sync::OnceLock<Arc<WalkBytes>> = std::sync::OnceLock::new();
        Arc::clone(PROCESS.get_or_init(|| WalkBytes::new(PAUSED_WALK_BYTES)))
    }

    /// Count `bytes` in if they fit in what is left.
    // fetch_update is deprecated in favor of try_update from Rust 1.99, but the
    // Pi binaries are built on 1.97, which lacks try_update.
    #[allow(deprecated)]
    fn take(&self, bytes: usize) -> bool {
        let fits = |held: usize| held.checked_add(bytes).filter(|&sum| sum <= self.most);
        let taken = self
            .held
            .fetch_update(AtomicOrdering::AcqRel, AtomicOrdering::Acquire, fits);
        taken.is_ok()
    }
}

/// A shard service's paused walks: the memory they count against, which
/// the shards of a process share, and the sets of segments they paused on,
/// which are the shard's own.
pub(in crate::node) struct PausedWalks {
    bytes: Arc<WalkBytes>,
    /// The set of segments the last walk paused on, and how many sets walks
    /// have paused on so far.
    last: watch::Sender<(Weak<OpenedSegmentSet>, u64)>,
}

impl PausedWalks {
    pub(in crate::node) fn new(bytes: Arc<WalkBytes>) -> Self {
        Self {
            bytes,
            last: watch::Sender::new((Weak::new(), 0)),
        }
    }

    /// The bytes the walks of the process's shards are counted with now.
    #[cfg(test)]
    pub(super) fn held_bytes(&self) -> usize {
        self.bytes.held.load(AtomicOrdering::Acquire)
    }

    /// Count `bytes` of walks over `set` in until what comes back is
    /// dropped, if they fit in what is left. Walks that do not fit are not
    /// counted, so they take no room from others.
    pub(super) fn hold(
        self: &Arc<Self>,
        bytes: usize,
        set: &Arc<OpenedSegmentSet>,
    ) -> Option<Held> {
        if !self.bytes.take(bytes) {
            return None;
        }
        Some(Held {
            walks: Arc::clone(self),
            bytes,
            segments: self.note(set),
        })
    }

    /// A walk paused on `set`.
    fn note(&self, set: &Arc<OpenedSegmentSet>) -> Segments {
        self.last.send_if_modified(|(last, sets)| {
            // The weak reference keeps the address from being used again.
            let new = last.as_ptr() != Arc::as_ptr(set);
            if new {
                *last = Arc::downgrade(set);
                *sets += 1;
            }
            new
        });
        Segments {
            number: self.last.borrow().1,
            last: self.last.subscribe(),
        }
    }
}

/// The share of [`PausedWalks`] one stream holds.
pub(super) struct Held {
    walks: Arc<PausedWalks>,
    bytes: usize,
    segments: Segments,
}

/// The set of segments a walk paused on.
#[derive(Clone)]
struct Segments {
    number: u64,
    last: watch::Receiver<(Weak<OpenedSegmentSet>, u64)>,
}

impl Segments {
    /// Returns when walks have paused on two sets newer than this one. A
    /// walk keeps the images it goes on over when a flush or a compaction
    /// has replaced them. None waits longer than this, so together they keep
    /// the images of two sets at most, however many wait and however often
    /// the shard compacts.
    async fn outdated(mut self) {
        let until = self.number + 2;
        let _ = self.last.wait_for(|(_, sets)| *sets >= until).await;
    }
}

impl Held {
    /// Returns when the node keeps these walks no longer
    /// ([`Segments::outdated`]).
    pub(super) fn outdated(&self) -> impl std::future::Future<Output = ()> + 'static {
        self.segments.clone().outdated()
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.walks
            .bytes
            .held
            .fetch_sub(self.bytes, AtomicOrdering::AcqRel);
    }
}
