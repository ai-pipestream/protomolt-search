//! The cache of a search that reads some shards at another copy.

use std::sync::atomic::AtomicU64;
use std::sync::Mutex;

use super::StatsCache;

impl StatsCache {
    /// A cache of its own that holds what this one does, except of `nodes`: for a
    /// search that reads those at another copy, whose versions are not theirs.
    pub(crate) fn without(&self, nodes: impl IntoIterator<Item = usize>) -> Self {
        let held = self.nodes.lock().expect("stats cache lock poisoned");
        let mut held = held.clone();
        let versions = self.versions.lock().expect("stats cache lock poisoned");
        let mut versions = versions.clone();
        for node in nodes {
            held[node].clear();
            versions[node] = None;
        }
        Self {
            nodes: Mutex::new(held),
            versions: Mutex::new(versions),
            fetches: AtomicU64::new(0),
        }
    }
}
