//! Online compaction of a shard's segment catalog.
//!
//! Fixes a cutoff, replays live rows into dense segments (rewriting full WAL
//! history when a log is present so later compactions and splits remain valid),
//! tails concurrent appends without holding the shard write lock, and swaps the
//! serving `ShardState` behind a crash-recoverable commit marker.

mod cutover;
mod from_segments;
mod preflight;
mod publish;
mod recovery;
mod rollback;
mod settlement;
pub(crate) use settlement::refuse_unsettled;
mod unsettled;
pub(crate) use unsettled::settle;
mod shadow;
mod staged_commit;
#[cfg(all(test, feature = "net"))]
mod tests;
mod work_dir;

pub(crate) use self::recovery::retire_staged_markers;
pub(crate) use self::recovery::PendingCommit;
#[cfg(test)]
pub(crate) use self::recovery::{CommitFault, FAIL_COMMIT};
pub use self::rollback::recover_interrupted;
pub(crate) use self::rollback::{retirable_copies, retire_copies};

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use tonic::Status;

use crate::exact_vectors::ExactVectorStore;
use crate::live_docs::LiveDocs;
use crate::node::{NodeServiceImpl, ShardState};
use crate::pb::{CompactShardRequest, CompactShardResponse};
use crate::segments::{SegmentCatalog, SegmentMetadata};
use crate::vector::VectorIndex;
use crate::wal;

use self::preflight::{probe_hard_links, probe_same_filesystem};
use self::work_dir::WorkDir;

/// Tail-pass size below which cutover preparation starts by default.
const DEFAULT_TAIL_BOUND: u32 = 256;
/// Unlocked tail passes before compaction gives up on a log that grows
/// faster than the shadow applies it. A backstop only: the stall rule
/// below is what fires in practice.
const MAX_TAIL_PASSES: u64 = 10_000;
/// Cutover attempts before refusing writes that keep advancing the WAL
/// during preparation.
const CUTOVER_RETRIES: usize = 16;
/// Consecutive unlocked passes that fail to read fewer records than the
/// smallest pass so far. Each pass pays an fsync the writer does not, so
/// once a pass is slow enough for the writer to refill the tail the loop
/// makes no progress and no later pass will: the refusal names it at
/// once instead of after the pass cap.
const STALLED_TAIL_PASSES: u64 = 8;
/// Passes between two lines in the node's log, for an operator who sees a
/// compaction take long because it gains only slowly on the writes.
const REPORT_TAIL_PASSES: u64 = 4;
/// Concurrent analysis streams the build and tail open per spec.
const ANALYSIS_STREAMS: usize = 2;
/// The commit marker's format, for a reader that finds a newer one.
const MARKER_FORMAT: u32 = 3;

/// The analyzer the build and the tail share: [`crate::reshard::Analyzer`]
/// over the node's own backend.
type Analyze<'a> = dyn FnMut(
        &[(
            &str,
            Option<&crate::pb::AnalysisSpec>,
            crate::analyzer::SessionLayers,
        )],
    ) -> Result<Vec<crate::postings::AnalyzedDoc>, String>
    + 'a;

/// The compaction work directory beside the index when the request
/// names none.
pub fn default_work_dir(index_path: &Path) -> PathBuf {
    let mut name = index_path.as_os_str().to_owned();
    name.push(".compact");
    PathBuf::from(name)
}

/// The commit marker's path: `<index path>.compact-commit`.
pub fn marker_path(index_path: &Path) -> PathBuf {
    let mut name = index_path.as_os_str().to_owned();
    name.push(".compact-commit");
    PathBuf::from(name)
}

/// The copy of the segment-set manifest a segmented cutover keeps for
/// rollback, beside the live one.
pub(crate) fn manifest_backup_path(root: &Path) -> PathBuf {
    let mut name = SegmentCatalog::manifest_path(root).as_os_str().to_owned();
    name.push(".pre-compact");
    PathBuf::from(name)
}

/// The live-docs sidecar as the cutover found it, kept beside the live one
/// for a rollback to restore.
pub(crate) fn live_docs_backup_path(index_path: &Path) -> PathBuf {
    let mut name = crate::node::live_docs_sidecar_path(index_path).into_os_string();
    name.push(".pre-compact");
    PathBuf::from(name)
}

/// Releases the per-shard compaction gate on drop.
struct CompactingGuard(std::sync::Arc<std::sync::atomic::AtomicBool>);

impl Drop for CompactingGuard {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::Release);
    }
}

/// What the preflight learned under the read lock.
struct Preflight {
    index_path: PathBuf,
    work_dir: PathBuf,
    gen_dir: PathBuf,
    cutoff_generation: u64,
    cutoff_clock: u64,
    /// Whose rows the log holds up to that clock.
    write_calls: wal::WriteCalls,
    manifest: wal::WalManifest,
    rows_now: u64,
    tombstones_now: u64,
    /// The live BM25 table and per-field fingerprints, `None` on a
    /// shard without documents.
    fields: Option<(Vec<String>, Vec<u64>)>,
    backend_kind: String,
    scoring_fingerprint: String,
    stats_epoch: u64,
    /// Integer column ordering the output segments; `None` keeps the bucket layout.
    partition: Option<String>,
    /// The live shard's column tables on the segment layout, given to
    /// the build so every output declares them.
    columns: Option<crate::reshard::ColumnTables>,
    /// The live shard's positions and sentence layers, for the same reason.
    layers: crate::reshard::FieldLayers,
    /// Sealed HNSW segments available for donor transplant and join-set
    /// graph merge during compaction.
    hnsw_sources: Option<crate::reshard::HnswCompactionSources>,
    /// The embedding the live catalog records, carried into the
    /// compacted set.
    embedding: Option<crate::segments::SegmentEmbedding>,
}

/// Row source selected at preflight: either the WAL or sealed segments on a
/// WAL-less catalog.
enum PreflightKind {
    Wal(Box<Preflight>),
    Segments(Box<SegmentPreflight>),
}

/// What the preflight of a catalog WITHOUT a WAL learned under the read
/// lock. The cutoff is the sealed set as it stood once the tail was
/// sealed at the start of the run; the tail that arrives after it is
/// caught up by sealing, never replayed (there is no log).
struct SegmentPreflight {
    index_path: PathBuf,
    work_dir: PathBuf,
    /// The cutoff snapshot: the sealed set and the shard-wide overlay as
    /// of the cutoff seal. The build reads only these.
    set: std::sync::Arc<crate::segments::OpenedSegmentSet>,
    overlay: LiveDocs,
    /// The catalog epoch at the cutoff.
    epoch: u64,
    rows_now: u64,
    tombstones_now: u64,
    /// The partition column the outputs are ordered by. Required on this
    /// path: there is no log whose bucket layout an unkeyed compaction
    /// would keep.
    partition: String,
    /// The shard's field table and per-field fingerprints.
    fields: Option<(Vec<String>, Vec<u64>)>,
    backend_kind: String,
    scoring_fingerprint: String,
    stats_epoch: u64,
}

/// A tail whose documents count and vectors count differ: compaction cuts
/// only at a row boundary.
struct MidRow {
    documents: usize,
    vectors: usize,
}

/// Staged from-segments cutover state: uncommitted final manifest catalog,
/// shadow serving state, translated live-doc overlay, and fence epochs.
struct PreparedSegmentCutover {
    multi_res_vectors: crate::multi_res::MultiResVectors,
    catalog: SegmentCatalog,
    shard: Option<crate::segmented::SegmentedShard>,
    index: Option<VectorIndex>,
    exact_vectors: Option<ExactVectorStore>,
    /// The live overlay translated onto the new labels.
    overlay: LiveDocs,
    /// The live catalog epoch this was prepared against.
    epoch: u64,
    /// The live overlay revision this was prepared against.
    revision: u64,
    /// The staged outputs (the rebuilt partitions), for the marker.
    staged_ids: Vec<String>,
    /// The cutoff set's segments, which the outputs replace.
    replaced_ids: Vec<String>,
    /// Rows sealed after the cutoff, carried over by the cutover.
    carried_rows: u64,
}

/// The shadow: a [`ShardState`] over the compacted image whose WAL is the
/// rewritten generation, plus the id map it extends as the tail applies.
struct Shadow {
    state: ShardState,
    /// Source global id -> shadow global id.
    id_map: BTreeMap<u64, u64>,
    /// The staged outputs: the compacted images, then the tail's rows in the
    /// pieces that were written out while it was replayed.
    staged: Vec<SegmentMetadata>,
    tail_records: u64,
    /// `(source clock, shadow clock)` of each delete and replacement the
    /// tail applied, in the order logged.
    tailed_retirements: Vec<(u64, u64)>,
    /// Whether the cutover's commit marker reached disk, or may have.
    marker_landed: bool,
}

/// The layout every compaction response reports.
const LAYOUT: &str = crate::snapshot_repository::LAYOUT_SEGMENTS;

impl NodeServiceImpl {
    /// Compact this shard online: the blocking entry point behind
    /// `NodeService.CompactShard` and in-process control-plane workers.
    /// The WAL path requires a Tokio runtime context for analysis sessions;
    /// the WAL-less from-segments path needs none.
    pub fn compact_shard(
        &self,
        request: &CompactShardRequest,
    ) -> Result<CompactShardResponse, Status> {
        let tail_bound = if request.tail_bound == 0 {
            DEFAULT_TAIL_BOUND
        } else {
            request.tail_bound
        } as usize;
        let _gate = self.claim_compaction()?;
        if !request.dry_run {
            self.check_ingest_fence()?;
        }
        let preflight = self.preflight_at_row_boundary(request)?;
        let preflight = match preflight {
            PreflightKind::Wal(preflight) => preflight,
            PreflightKind::Segments(preflight) => {
                return self.compact_from_segments(request, *preflight, tail_bound);
            }
        };
        let handle = tokio::runtime::Handle::try_current().map_err(|_| {
            Status::failed_precondition(
                "compaction analyzes documents through the node's analysis backend and needs a \
                 Tokio runtime context",
            )
        })?;
        if request.dry_run {
            return Ok(CompactShardResponse {
                rows_before: preflight.rows_now,
                rows_after: preflight.rows_now,
                tombstones_reclaimed: preflight.tombstones_now,
                wal_generation: preflight.cutoff_generation + 1,
                cutoff_clock: preflight.cutoff_clock,
                layout: LAYOUT.to_string(),
                dry_run: true,
                stats_epoch: preflight.stats_epoch,
                partition_column: preflight.partition.clone().unwrap_or_default(),
                ..Default::default()
            });
        }
        probe_hard_links(&preflight.index_path)?;
        // The prefix through the cutoff goes to disk before the replay
        // reads it; writes keep landing on the live shard meanwhile.
        self.sync_live_wal(&preflight)?;
        let work_dir = self.clear_and_claim(&preflight.index_path, &preflight.work_dir)?;
        probe_same_filesystem(&preflight.work_dir, &wal::wal_dir(&preflight.index_path))?;

        let mut analyze = self.analyzer(&handle);
        let mut marker_landed = false;
        let outcome =
            self.build_and_cut_over(&preflight, tail_bound, &mut analyze, &mut marker_landed);
        // After a success, everything the directory held was moved or copied
        // into place, and the closing flush wrote the images it still mapped
        // from there. A run that stopped before its commit marker published
        // nothing and left nothing there to inspect.
        if outcome.is_ok() || !marker_landed {
            work_dir.remove();
        }
        outcome
    }

    /// Clear what an earlier run left in the shard's catalog and in the work
    /// directory, and claim that directory. The preflight has passed: no
    /// cutover is pending or waits for a rollback that needs any of it.
    fn clear_and_claim(&self, index_path: &Path, work_dir: &Path) -> Result<WorkDir, Status> {
        crate::segments::clear_compaction_leftovers(&crate::node::segments_root(index_path))
            .map_err(Status::failed_precondition)?;
        WorkDir::claim(index_path, work_dir)
    }

    /// Claim the per-shard compaction gate, refusing a second concurrent run.
    fn claim_compaction(&self) -> Result<CompactingGuard, Status> {
        if self
            .compacting
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::Acquire,
                std::sync::atomic::Ordering::Relaxed,
            )
            .is_err()
        {
            return Err(Status::failed_precondition(
                "a compaction is already running on this shard",
            ));
        }
        Ok(CompactingGuard(std::sync::Arc::clone(&self.compacting)))
    }
}

#[cfg(test)]
pub(crate) mod segment_staging_hook {
    //! A test seam in a compaction, a flush or the start of a write: called
    //! on the thread that runs it at a [`Point`], so a test can write through
    //! the node exactly then (or fail the run there). Keyed by point and
    //! index path; one-shot.
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};

    /// Where in the run the hook fires.
    #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    pub(crate) enum Point {
        /// In a calibration: before it looks at the rows of the shard, with
        /// no shard lock held.
        Calibrating,
        /// From segments: once the outputs are staged, before the tail
        /// catch-up.
        Staged,
        /// From the log: once the tail has caught up, before the cutover
        /// fences writers.
        CaughtUp,
        /// From the log: while the live WAL is synced, before the run notes
        /// it as synced, with no shard lock held.
        LiveWalSyncing,
        /// Either path: once the cutover's rollback inputs and marker are on
        /// disk, before it takes the shard's write lock. It holds the
        /// mutation gate and the seal lock.
        CommitStaged,
        /// From segments: in the cutover, under the mutation gate, after the check for
        /// documents awaiting vectors and before the cutover's tail seal.
        CutoverSeal,
        /// From segments: once the cutover has swapped the serving state,
        /// before its closing flush.
        ClosingFlush,
        /// Ingest found the tail full, before it is sealed, with no lock
        /// held.
        SealDue,
        /// In any flush of the shard: once the log is synced, before the
        /// seal, with no lock held.
        FlushSynced,
        /// In any flush of the shard: once its rows are sealed, with no
        /// lock held.
        FlushSealed,
        /// In an export that takes what is sealed: once its last flush is
        /// over, before it holds the seals off.
        ExportFlushed,
        /// Of the rows that the log kept in a stop, once the documents are
        /// back, before their vectors, with no lock held.
        DocumentsBack,
        /// In a write of a row, a delete, a replacement or a mapping, and
        /// where a shard is closed for clients as a copy: before it waits for
        /// the shard's lock.
        ShardAwaited,
        /// In a stream that writes: once the shard's fence allows it, before
        /// it takes the shard's one place for such a stream.
        IngestAllowed,
    }

    type Hook = Box<dyn FnOnce(&super::NodeServiceImpl) -> Result<(), String> + Send>;
    static HOOKS: std::sync::Mutex<BTreeMap<(Point, PathBuf), Hook>> =
        std::sync::Mutex::new(BTreeMap::new());

    /// Install a hook at [`Point::Staged`].
    pub(crate) fn install(
        index_path: PathBuf,
        hook: impl FnOnce(&super::NodeServiceImpl) -> Result<(), String> + Send + 'static,
    ) {
        install_at(Point::Staged, index_path, hook);
    }

    pub(crate) fn install_at(
        point: Point,
        index_path: PathBuf,
        hook: impl FnOnce(&super::NodeServiceImpl) -> Result<(), String> + Send + 'static,
    ) {
        assert!(HOOKS
            .lock()
            .unwrap()
            .insert((point, index_path), Box::new(hook))
            .is_none());
    }

    pub(super) fn run(
        point: Point,
        node: &super::NodeServiceImpl,
        index_path: &Path,
    ) -> Result<(), String> {
        let hook = HOOKS
            .lock()
            .unwrap()
            .remove(&(point, index_path.to_path_buf()));
        match hook {
            Some(hook) => hook(node),
            None => Ok(()),
        }
    }

    /// Runs the shard's hook at `point` of a call to the node.
    pub(crate) fn run_in_call(
        point: Point,
        node: &super::NodeServiceImpl,
        index_path: &Path,
    ) -> Result<(), tonic::Status> {
        run(point, node, index_path)
            .map_err(|error| tonic::Status::internal(format!("test hook: {error}")))
    }
}
