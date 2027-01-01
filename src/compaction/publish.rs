//! The part of a cutover that waits for the disk. It runs between two short
//! holds of the shard's write lock, so searches go on with the old rows until
//! the new ones are published.
//!
//! The cutover has the mutation gate and the seal lock all the while, which
//! keep writes, seals, exports and installed snapshots out. What needs neither
//! goes by [`ShardState::cutover_under_way`].

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tonic::Status;

use crate::node::{write_shard, Bm25Shard, NodeServiceImpl, ShardState};
use crate::segments::{CatalogCutover, OpenedSegmentSet, SegmentCatalog};

use super::rollback::roll_back_own_cutover;

/// The sealed rows that the shard serves while its cutover publishes others.
pub(super) struct Serving {
    catalog: SegmentCatalog,
    set: Arc<OpenedSegmentSet>,
}

impl Serving {
    /// Note in the shard that a cutover is under way, and what it serves until
    /// that is over. Call it once every check under this lock has passed.
    pub(super) fn until_the_swap(guard: &mut ShardState) -> Result<Self, Status> {
        let Some(Bm25Shard::Segmented(shard)) = guard.bm25.as_ref() else {
            return Err(Status::aborted(
                "serving shard changed layout before compaction cutover",
            ));
        };
        let serving = Self {
            catalog: shard.catalog().clone(),
            set: Arc::clone(shard.snapshot()),
        };
        guard.cutover_under_way = true;
        Ok(serving)
    }

    pub(super) fn epoch(&self) -> u64 {
        self.set.epoch()
    }
}

/// What a cutover does in the shard that [`Serving`] was taken from.
pub(super) struct Steps<P, C, S> {
    /// With no lock on the shard: land the marker and publish. One that fails
    /// has rolled back what it did.
    pub(super) publish: P,
    /// Under the write lock: whether the shard is still as it was when the
    /// cutover began.
    pub(super) is_unchanged: C,
    /// Under the same lock: serve the new rows, and return the old state.
    pub(super) swap: S,
}

impl NodeServiceImpl {
    /// Run `steps` over the generation that `serving` names. Returns the state
    /// replaced, for the caller to drop, and how long the swap had the lock.
    ///
    /// A shard that changed while the disk was busy keeps what it serves, and
    /// the cutover is rolled back as a failed publication is. Its marker lands
    /// before anything else and goes last, so the next open finishes a rollback
    /// that a crash cut short.
    pub(super) fn publish_and_swap<T>(
        &self,
        index_path: &Path,
        shadow: &SegmentCatalog,
        serving: &Serving,
        steps: Steps<
            impl FnOnce(&CatalogCutover<'_>) -> Result<T, Status>,
            impl FnOnce(&mut ShardState, &T) -> Result<(), Status>,
            impl FnOnce(&mut ShardState, T) -> ShardState,
        >,
    ) -> Result<(ShardState, Duration), Status> {
        let cut_over = |cutover: &CatalogCutover<'_>| {
            let published = (steps.publish)(cutover)?;
            let mut guard = write_shard(&self.state);
            let started = Instant::now();
            if let Err(changed) = (steps.is_unchanged)(&mut guard, &published) {
                drop(guard);
                roll_back_own_cutover(index_path);
                return Err(changed);
            }
            let previous = (steps.swap)(&mut guard, published);
            Ok((previous, started.elapsed()))
        };
        let outcome = self.stop_serving_if_it_panics(|| {
            shadow
                .with_caught_up_shadow(&serving.catalog, &serving.set, cut_over)
                .map_err(Status::aborted)?
        });
        if outcome.is_err() {
            write_shard(&self.state).cutover_under_way = false;
        }
        outcome
    }

    /// A rollback that can't finish panics, and the shard must not go on over
    /// files in that state. A serving process ends with it; any other host finds
    /// the shard's lock poisoned, as after every panic of a write.
    fn stop_serving_if_it_panics<T>(&self, run: impl FnOnce() -> T) -> T {
        let run = std::panic::AssertUnwindSafe(run);
        std::panic::catch_unwind(run).unwrap_or_else(|panic| {
            let _poisoned = write_shard(&self.state);
            std::panic::resume_unwind(panic)
        })
    }
}

/// The refusal of a cutover whose shard changed while it was published.
pub(super) fn changed_meanwhile() -> Status {
    Status::aborted(
        "the shard changed while its compaction was being published, so the compaction was \
         rolled back and the shard goes on with the rows it had; compact it again",
    )
}
