//! The processor lanes that exact FP32 scoring runs on.
//!
//! A request waits for one lane, which it keeps until it has its result, and
//! takes lanes that nobody uses for each piece of rows it scores. Alone it
//! scores on as many as those rows keep busy; beside others each scores on its
//! own, so requests run side by side and the threads that score never
//! outnumber the lanes.
//!
//! A request waits for its lane before it takes the shard's lock, never under
//! it: the request holding the last lane may be waiting for that lock behind a
//! writer, and the writer for this request.
//!
//! Nor does a scan with a lane wait for its reader: what the reader has not
//! read waits in memory. The reader may be waiting for a scan that has no lane
//! yet, because a scoped search reads no rows before every shard has begun.

use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex, OnceLock};

use tokio::sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit};
use tonic::Status;

use crate::exact_vectors::{ExactVectorStore, ScoredSlots};

/// A pool of lanes.
#[derive(Clone)]
pub(in crate::node) struct ExactLanes {
    size: usize,
    free: Arc<Semaphore>,
}

impl ExactLanes {
    pub(in crate::node) fn new(size: usize) -> Self {
        Self {
            size,
            free: Arc::new(Semaphore::new(size)),
        }
    }

    /// The process's pool of `size` lanes. Every shard a process serves scans
    /// on the same processors, and one query scans all of them at once, so the
    /// shards that are configured alike share one pool.
    pub(in crate::node) fn shared(size: usize) -> Self {
        static POOLS: OnceLock<Mutex<BTreeMap<usize, ExactLanes>>> = OnceLock::new();
        POOLS
            .get_or_init(Mutex::default)
            .lock()
            .expect("exact lane pools poisoned")
            .entry(size)
            .or_insert_with(|| Self::new(size))
            .clone()
    }

    /// Wait for one lane.
    pub(in crate::node) async fn hold(&self) -> Result<HeldLane, Status> {
        let own = Arc::clone(&self.free)
            .acquire_owned()
            .await
            .map_err(|_| Status::unavailable("exact rerank worker budget closed"))?;
        Ok(HeldLane {
            pool: self.clone(),
            _own: own,
        })
    }

    /// Up to `wanted` lanes of those nobody holds now.
    fn take_free(&self, wanted: usize) -> Option<SemaphorePermit<'_>> {
        let mut lanes = wanted;
        while lanes > 0 {
            lanes = lanes.min(self.free.available_permits());
            match self.free.try_acquire_many(u32::try_from(lanes).ok()?) {
                Ok(taken) => return (lanes > 0).then_some(taken),
                // Another request took some in between: ask for fewer.
                Err(_) => lanes -= 1,
            }
        }
        None
    }
}

/// The lane one request keeps while it scores.
pub(in crate::node) struct HeldLane {
    pool: ExactLanes,
    _own: OwnedSemaphorePermit,
}

impl HeldLane {
    /// Score `slots` on this lane and on the free ones that the rows keep
    /// busy: the store says how many those are, and no other is taken. The
    /// scores do not depend on how many lanes there were.
    pub(in crate::node) fn score(
        &self,
        exact: &ExactVectorStore,
        query: &[f32],
        slots: &[usize],
    ) -> io::Result<ScoredSlots> {
        self.with_lanes(|take| exact.score_slots_on(query, slots, self.pool.size, take))
    }

    /// Run `work`, which asks once for the lanes it keeps busy and is told how
    /// many it got. They stay taken until `work` is done.
    fn with_lanes<T>(&self, work: impl FnOnce(&mut dyn FnMut(usize) -> usize) -> T) -> T {
        let mut extra = None;
        work(&mut |useful| {
            let (lanes, taken) = self.lanes_for(useful);
            extra = taken;
            lanes
        })
    }

    /// This lane and those free ones that bring it to `useful`, and how many
    /// that makes.
    fn lanes_for(&self, useful: usize) -> (usize, Option<SemaphorePermit<'_>>) {
        let taken = self.pool.take_free(useful.saturating_sub(1));
        let lanes = 1 + taken.as_ref().map_or(0, SemaphorePermit::num_permits);
        (lanes, taken)
    }
}

#[cfg(test)]
#[path = "exact_lanes_tests.rs"]
mod tests;
