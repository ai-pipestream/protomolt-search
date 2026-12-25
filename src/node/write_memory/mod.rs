//! The memory a process spends on rows that are not in a segment yet.
//!
//! A shard gathers new rows in heap and writes them to a segment later.
//! Counting those rows bounds nothing: a row takes what its text and its
//! vector take, and a process serves many shards. One [`WriteMemory`]
//! covers every shard of a process. It counts the rows of every tail, the
//! rows a seal is writing out, and the documents each open ingest stream
//! has in flight. The largest tail is written out before the limit is
//! reached; a write that finds it reached waits for that, or for the vectors
//! that keep a tail from being written out, and is refused when neither comes.

mod room;
pub(in crate::node) use self::room::Room;

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};

use super::storage::TailSealer;
use super::{Bm25Shard, ShardState, VectorIndex};
use crate::usable_memory::usable_memory;

/// A memory limit for unsealed rows, shared by its clones.
#[derive(Clone)]
pub struct WriteMemory {
    shared: Arc<Shared>,
}

struct Shared {
    limit: u64,
    /// Bytes of rows in tails, and of those a seal is writing out.
    unsealed: AtomicU64,
    /// Bytes of documents and vectors received and not yet applied.
    in_flight: AtomicU64,
    early_seals: AtomicU64,
    refused: AtomicU64,
    /// Every shard that writes under this limit.
    shards: Mutex<Vec<Weak<TailSealer>>>,
    /// Held while a tail is written out to make room: one at a time, and
    /// the writes that wait for it queue here.
    making_room: Arc<tokio::sync::Mutex<()>>,
    /// Told when vectors that documents waited for have landed.
    landed: tokio::sync::Notify,
    /// Use at which it is worth looking for a tail to write out again,
    /// after a look that found none.
    look_again_at: AtomicU64,
}

/// Counts and locks that guard no data: a panic leaves nothing half done.
impl std::panic::RefUnwindSafe for Shared {}

/// What a [`WriteMemory`] holds, and what reaching it has cost.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriteMemoryUse {
    /// The limit in bytes; `u64::MAX` when there is none.
    pub limit_bytes: u64,
    /// Bytes of rows in no published segment yet.
    pub unsealed_bytes: u64,
    /// Bytes received and not yet applied.
    pub in_flight_bytes: u64,
    /// Tails written out to make room.
    pub early_seals: u64,
    /// Writes refused for want of room.
    pub refused: u64,
}

/// The live limits of this process, for [`WriteMemory::process_use`].
static LIVE: Mutex<Vec<Weak<Shared>>> = Mutex::new(Vec::new());

fn lock<T>(list: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    list.lock().unwrap_or_else(PoisonError::into_inner)
}

impl WriteMemory {
    /// Hold at most `bytes` of unsealed rows.
    pub fn with_limit(bytes: u64) -> Self {
        let shared = Arc::new(Shared {
            limit: bytes,
            unsealed: AtomicU64::new(0),
            in_flight: AtomicU64::new(0),
            early_seals: AtomicU64::new(0),
            refused: AtomicU64::new(0),
            shards: Mutex::new(Vec::new()),
            making_room: Arc::default(),
            landed: tokio::sync::Notify::new(),
            look_again_at: AtomicU64::new(0),
        });
        let mut live = lock(&LIVE);
        live.retain(|other| other.strong_count() > 0);
        live.push(Arc::downgrade(&shared));
        Self { shared }
    }

    /// The limit in bytes; `None` when there is none.
    pub fn limit_bytes(&self) -> Option<u64> {
        (self.shared.limit != u64::MAX).then_some(self.shared.limit)
    }

    /// What is held under this limit now.
    pub fn usage(&self) -> WriteMemoryUse {
        self.shared.usage()
    }

    /// The uses of every live limit in the process together.
    pub fn process_use() -> WriteMemoryUse {
        let live: Vec<Arc<Shared>> = lock(&LIVE).iter().filter_map(Weak::upgrade).collect();
        live.iter()
            .map(|shared| shared.usage())
            .fold(WriteMemoryUse::default(), |total, one| WriteMemoryUse {
                limit_bytes: total.limit_bytes.saturating_add(one.limit_bytes),
                unsealed_bytes: total.unsealed_bytes + one.unsealed_bytes,
                in_flight_bytes: total.in_flight_bytes + one.in_flight_bytes,
                early_seals: total.early_seals + one.early_seals,
                refused: total.refused + one.refused,
            })
    }

    /// Put a shard's tail under this limit, for as long as the shard lives.
    pub(in crate::node) fn cover(&self, shard: &Arc<TailSealer>) {
        let mut shards = lock(&self.shared.shards);
        shards.retain(|other| other.strong_count() > 0);
        shards.push(Arc::downgrade(shard));
    }

    /// Count `bytes` received and not yet applied until the returned value
    /// drops.
    pub(in crate::node) fn receive(&self, bytes: u64) -> InFlight {
        self.shared.in_flight.fetch_add(bytes, Relaxed);
        InFlight {
            shared: Arc::clone(&self.shared),
            bytes,
        }
    }
}

/// A quarter of the memory this process may use, beside the half
/// [`ScanMemory`](crate::vector::ScanMemory) takes; no limit on a host that
/// does not say how much it has. Every default is the same one limit, as
/// there.
impl Default for WriteMemory {
    fn default() -> Self {
        static PROCESS: OnceLock<WriteMemory> = OnceLock::new();
        let quarter = || usable_memory().map_or(u64::MAX, |bytes| bytes / 4);
        PROCESS.get_or_init(|| Self::with_limit(quarter())).clone()
    }
}

impl std::fmt::Debug for WriteMemory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.usage().fmt(f)
    }
}

impl Shared {
    fn held(&self) -> u64 {
        self.unsealed.load(Relaxed) + self.in_flight.load(Relaxed)
    }

    fn usage(&self) -> WriteMemoryUse {
        WriteMemoryUse {
            limit_bytes: self.limit,
            unsealed_bytes: self.unsealed.load(Relaxed),
            in_flight_bytes: self.in_flight.load(Relaxed),
            early_seals: self.early_seals.load(Relaxed),
            refused: self.refused.load(Relaxed),
        }
    }
}

/// Bytes received by an open stream; dropped, they are applied or refused.
pub(in crate::node) struct InFlight {
    shared: Arc<Shared>,
    bytes: u64,
}

impl InFlight {
    pub(in crate::node) fn grow(&mut self, bytes: u64) {
        self.shared.in_flight.fetch_add(bytes, Relaxed);
        self.bytes += bytes;
    }

    pub(in crate::node) fn shrink(&mut self, bytes: u64) {
        let bytes = bytes.min(self.bytes);
        self.shared.in_flight.fetch_sub(bytes, Relaxed);
        self.bytes -= bytes;
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.shrink(self.bytes);
    }
}

/// What one shard state's unsealed rows count for; dropped with the state.
#[derive(Default)]
pub(crate) struct UnsealedRows {
    counted: Option<(Arc<Shared>, u64)>,
    /// Bytes left out of the count: a compaction's copy of the rows written
    /// while it ran. No write can have them sealed before the cutover, and
    /// its closing flush is what seals them then. They were in memory before
    /// it, so counting them at that moment would only stop the writes of
    /// every shard until that flush is done.
    outside: u64,
}

impl UnsealedRows {
    /// The rows of a compaction's shadow.
    pub(crate) fn in_shadow() -> Self {
        Self {
            counted: None,
            outside: u64::MAX,
        }
    }

    /// Whether the shard holds rows that are left out of the count.
    pub(in crate::node) fn leaves_some_out(&self) -> bool {
        self.outside > 0
    }

    /// Leave nothing out of the count any more. Returns what was.
    pub(in crate::node) fn end_exemption(&mut self) -> u64 {
        std::mem::take(&mut self.outside)
    }

    fn set(&mut self, memory: &WriteMemory, bytes: u64) {
        let bytes = bytes.saturating_sub(self.outside);
        let before = match &self.counted {
            Some((shared, before)) if Arc::ptr_eq(shared, &memory.shared) => *before,
            _ => {
                self.release();
                0
            }
        };
        // In one step, so that no write finds the rows counted twice.
        if bytes >= before {
            memory.shared.unsealed.fetch_add(bytes - before, Relaxed);
        } else {
            memory.shared.unsealed.fetch_sub(before - bytes, Relaxed);
        }
        self.counted = Some((Arc::clone(&memory.shared), bytes));
    }

    fn release(&mut self) {
        if let Some((shared, bytes)) = self.counted.take() {
            shared.unsealed.fetch_sub(bytes, Relaxed);
        }
    }
}

impl Drop for UnsealedRows {
    fn drop(&mut self) {
        self.release();
    }
}

impl ShardState {
    /// Count what this state's unsealed rows take now. Called by everything
    /// that adds, seals or replaces them.
    pub(in crate::node) fn count_unsealed(&mut self, memory: &WriteMemory) {
        let bytes = self.unsealed_bytes();
        self.unsealed.set(memory, bytes);
    }

    /// A shadow serves from now on: the rows it brings stay out of the count
    /// until a seal has written them, and those that follow count.
    pub(crate) fn count_after_cutover(&mut self) {
        self.unsealed = UnsealedRows {
            counted: None,
            outside: self.unsealed_bytes(),
        };
    }

    /// The bytes of unsealed rows that count against the limit.
    pub(in crate::node) fn counted_bytes(&self) -> u64 {
        self.unsealed_bytes().saturating_sub(self.unsealed.outside)
    }

    /// The heap the rows outside every segment take.
    pub(in crate::node) fn unsealed_bytes(&self) -> u64 {
        let documents = match &self.bm25 {
            None => 0,
            Some(Bm25Shard::Building(store)) => store.heap_bytes(),
            Some(Bm25Shard::Segmented(shard)) => {
                let frozen = shard.frozen().map_or(0, |(_, _, store)| store.heap_bytes());
                shard.tail().heap_bytes() + frozen
            }
        };
        let vectors = self.index.as_ref().map_or(0, VectorIndex::unsealed_bytes);
        let exact = self.exact_vectors.as_ref().map_or(0, |s| s.heap_bytes());
        documents + vectors + exact
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_default_is_one_limit() {
        let (one, other) = (WriteMemory::default(), WriteMemory::default());
        assert!(Arc::ptr_eq(&one.shared, &other.shared));
    }
}
