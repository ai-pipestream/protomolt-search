//! The memory a process spends on keeping mapped vector images ready to
//! scan.
//!
//! A sealed image is served from its file, and its bytes have to be
//! arranged for the kernel before a scan can score them. Arranging costs
//! many times the scoring, so what a scan arranged stays in memory for the
//! next one, up to a limit. One [`ScanMemory`] covers every image a process
//! maps; what does not fit under the limit is arranged again by each scan.

use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};

use turbovec::ChunkCache;

/// A memory limit for arranged vectors, shared by its clones.
#[derive(Clone, Debug)]
pub struct ScanMemory {
    cache: Arc<ChunkCache>,
}

/// What a [`ScanMemory`] holds, needs, and how often it had no room.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScanMemoryUse {
    /// Bytes of arranged vectors held now.
    pub used_bytes: u64,
    /// Bytes every open image together takes, fully arranged.
    pub needed_bytes: u64,
    /// Pieces of an image arranged and kept.
    pub kept: u64,
    /// Pieces arranged for one scan and dropped, for want of room.
    pub repeated: u64,
}

/// The live limits of this process, for [`ScanMemory::process_use`].
static LIVE: Mutex<Vec<Weak<ChunkCache>>> = Mutex::new(Vec::new());

impl ScanMemory {
    /// Keep at most `bytes` of arranged vectors; zero keeps none.
    pub fn with_limit(bytes: u64) -> Self {
        let limit = usize::try_from(bytes).unwrap_or(usize::MAX);
        let cache = ChunkCache::with_limit(limit);
        let mut live = LIVE.lock().unwrap_or_else(PoisonError::into_inner);
        live.retain(|other| other.strong_count() > 0);
        live.push(Arc::downgrade(&cache));
        Self { cache }
    }

    /// The limit in bytes; `None` when there is none.
    pub fn limit_bytes(&self) -> Option<u64> {
        self.cache.stats().limit_bytes.map(|bytes| bytes as u64)
    }

    /// What this limit's images use and need now.
    pub fn usage(&self) -> ScanMemoryUse {
        usage(&self.cache)
    }

    /// The uses of every live limit in the process together.
    pub fn process_use() -> ScanMemoryUse {
        let live: Vec<Arc<ChunkCache>> = LIVE
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        live.iter()
            .map(|cache| usage(cache))
            .fold(ScanMemoryUse::default(), |total, one| ScanMemoryUse {
                used_bytes: total.used_bytes + one.used_bytes,
                needed_bytes: total.needed_bytes + one.needed_bytes,
                kept: total.kept + one.kept,
                repeated: total.repeated + one.repeated,
            })
    }

    /// What an operator needs to know once the images are open: the limit,
    /// what the images need, and whether they fit.
    pub fn startup_report(&self) -> String {
        let needed = self.usage().needed_bytes;
        match self.limit_bytes() {
            Some(limit) if needed > limit => format!(
                "WARNING: scan memory: the sealed vector images need {needed} bytes arranged \
                 for scanning and the limit is {limit}. Every full scan arranges the other {} \
                 bytes again, which is many times slower than scoring them. Raise \
                 --scan-memory-bytes, or serve fewer vectors from this node.",
                needed - limit
            ),
            Some(limit) => {
                format!("scan memory: sealed vector images need {needed} bytes, limit {limit}")
            }
            None => format!("scan memory: sealed vector images need {needed} bytes, no limit"),
        }
    }

    pub(super) fn cache(&self) -> &Arc<ChunkCache> {
        &self.cache
    }
}

/// Half of the memory this process may use, so that arranged vectors leave
/// room for postings, the tail, and the page cache; no limit on a host
/// that does not say how much it has.
impl Default for ScanMemory {
    fn default() -> Self {
        static USABLE: OnceLock<Option<u64>> = OnceLock::new();
        let usable = USABLE.get_or_init(|| usable_memory(Path::new("/")));
        Self::with_limit(usable.map_or(u64::MAX, |bytes| bytes / 2))
    }
}

fn usage(cache: &ChunkCache) -> ScanMemoryUse {
    let stats = cache.stats();
    ScanMemoryUse {
        used_bytes: stats.used_bytes as u64,
        needed_bytes: stats.needed_bytes as u64,
        kept: stats.kept_assemblies,
        repeated: stats.unkept_assemblies,
    }
}

/// The machine's memory, or the container's where that is less: a process
/// past its container's limit is killed however much the machine has.
fn usable_memory(root: &Path) -> Option<u64> {
    let read = |path: &str| std::fs::read_to_string(root.join(path)).ok();
    let machine = read("proc/meminfo").and_then(|text| {
        let line = text.lines().find(|line| line.starts_with("MemTotal:"))?;
        let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
        kib.checked_mul(1024)
    });
    // Version 2 writes `max` where there is no limit, which does not
    // parse; version 1 writes a number past any machine's memory.
    let container = [
        "sys/fs/cgroup/memory.max",
        "sys/fs/cgroup/memory/memory.limit_in_bytes",
    ]
    .iter()
    .find_map(|path| read(path)?.trim().parse::<u64>().ok());
    machine.into_iter().chain(container).min()
}

#[cfg(test)]
#[path = "scan_memory_tests.rs"]
mod tests;
