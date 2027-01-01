//! The commit marker of a cutover, what the cutover keeps for a rollback,
//! and the commit that retires it.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::segments::{SegmentCatalog, SegmentSetManifest};

use super::rollback::roll_back_own_cutover;
use super::settlement::Settlement;
use super::{live_docs_backup_path, manifest_backup_path, marker_path};

/// The on-disk commit marker (`<index path>.compact-commit`): written
/// and fsynced before the cutover renames anything, removed by the
/// commit. Its presence at open is the evidence of a cutover that never
/// committed, and everything a rollback needs is in it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct CommitMarker {
    pub(super) format: u32,
    pub(super) old_wal_generation: u64,
    pub(super) new_wal_generation: u64,
    /// The from-segments path (a catalog without a WAL) writes no
    /// rewritten generation: both generations above are 0 and a rollback
    /// removes no log.
    pub(super) walless: bool,
    pub(super) work_dir: PathBuf,
    /// The outputs staged under the catalog and the inputs they
    /// replace, by id.
    pub(super) staged_segments: Vec<String>,
    pub(super) replaced_segments: Vec<String>,
    /// Whether the cutover kept the live-docs sidecar it found; without
    /// one there was none, and a rollback removes any a flush wrote since.
    pub(super) live_docs_kept: bool,
    /// Whether the cutover kept a copy of the segment-set manifest it
    /// found; without one the catalog had published none, and a rollback
    /// removes the manifest the cutover published.
    pub(super) manifest_kept: bool,
}

/// A cutover that has swapped state and files but not yet committed. Its
/// closing flush commits it once the images are on disk. A failure retains
/// the pending owner and its rollback inputs.
#[derive(Debug)]
pub(crate) struct PendingCommit {
    pub(super) index_path: PathBuf,
    pub(super) marker: CommitMarker,
    pub(super) settlement: Settlement,
}

impl PendingCommit {
    pub(crate) fn uncertainty(&self) -> Option<&str> {
        match &self.settlement {
            Settlement::Uncertain(reason) => Some(reason),
            _ => None,
        }
    }

    /// Retire replaced inputs only after the marker removal is durable.
    /// Cleanup failures can leave unreferenced files for offline retirement.
    pub(crate) fn complete(&mut self) -> std::io::Result<()> {
        self.settlement.finish(&self.index_path, &self.marker)?;
        if !self.marker.walless {
            let wal_dir = crate::wal::wal_dir(&self.index_path);
            crate::wal::remember(&wal_dir, self.marker.new_wal_generation);
        }
        let retire_dir = |dir: &Path| {
            if dir.exists() {
                if let Err(error) = std::fs::remove_dir_all(dir) {
                    eprintln!(
                        "compaction: retiring {} failed ({error}); remove it by hand",
                        dir.display()
                    );
                }
            }
        };
        let retire_file = |file: &Path| {
            if file.exists() {
                if let Err(error) = std::fs::remove_file(file) {
                    eprintln!(
                        "compaction: retiring {} failed ({error}); remove it by hand",
                        file.display()
                    );
                }
            }
        };
        let root = crate::node::segments_root(&self.index_path);
        for id in &self.marker.replaced_segments {
            retire_dir(&SegmentCatalog::segment_dir(&root, id));
        }
        retire_file(&manifest_backup_path(&root));
        retire_file(&live_docs_backup_path(&self.index_path));
        Ok(())
    }
}

/// Keep the live-docs sidecar as the cutover finds it, for a rollback to
/// restore: the closing flush and every Flush after it rewrite it for the
/// new generation's rows. A flush replaces the sidecar by rename, so a
/// hard link keeps the bytes the cutover found. Returns whether there was
/// one to keep.
pub(super) fn keep_live_docs(index_path: &Path) -> std::io::Result<bool> {
    let live = crate::node::live_docs_sidecar_path(index_path);
    let kept = live_docs_backup_path(index_path);
    let named = |error: std::io::Error, what: String| {
        std::io::Error::new(error.kind(), format!("{what}: {error}"))
    };
    // A copy a committed cutover failed to retire.
    match std::fs::remove_file(&kept) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(named(error, format!("remove {}", kept.display()))),
    }
    let found = match std::fs::hard_link(&live, &kept) {
        Ok(()) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => {
            let what = format!("hard-link {} to {}", live.display(), kept.display());
            return Err(named(error, what));
        }
    };
    crate::postings::fsync_parent(&kept)?;
    Ok(found)
}

/// Keep a copy of the segment-set manifest as the cutover finds it, for a
/// rollback to write back. Returns the manifest, `None` when the catalog
/// has published none: there is nothing to copy, and the marker says so.
/// A manifest that is there but cannot be read refuses the cutover, since
/// the rollback of a marker that records none removes whatever manifest is
/// on disk and every segment.
pub(super) fn keep_manifest(root: &Path) -> Result<Option<SegmentSetManifest>, String> {
    let manifest = SegmentCatalog::read_manifest(root)?;
    if let Some(manifest) = &manifest {
        crate::segments::write_manifest_file(&manifest_backup_path(root), manifest)?;
    }
    Ok(manifest)
}

/// A test's injected failure at `step`, once, when one is armed there.
#[cfg(test)]
pub(super) fn injected(step: CommitFault) -> std::io::Result<()> {
    if FAIL_COMMIT.with(|fail| fail.get() == Some(step)) {
        FAIL_COMMIT.with(|fail| fail.set(None));
        if step == CommitFault::InterruptedUnlink {
            return Err(std::io::ErrorKind::Interrupted.into());
        }
        if matches!(
            step,
            CommitFault::UnlinkIo | CommitFault::UnlinkLandedIo | CommitFault::SyncIo
        ) {
            return Err(std::io::Error::from_raw_os_error(libc::EIO));
        }
        return Err(std::io::Error::other(format!(
            "injected commit failure at {step:?}"
        )));
    }
    Ok(())
}

/// Where a test fails the next commit on its thread.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CommitFault {
    /// Retryable interruption before the unlink is issued.
    Removal,
    /// Retryable interruption before the directory sync is issued.
    DirectorySync,
    InterruptedUnlink,
    UnlinkIo,
    UnlinkLandedIo,
    SyncIo,
}

#[cfg(test)]
thread_local! {
    /// Fails the next [`PendingCommit::complete`] on this thread at the given step.
    pub(crate) static FAIL_COMMIT: std::cell::Cell<Option<CommitFault>> =
        const { std::cell::Cell::new(None) };
}

/// A commit marker written and synced under a temporary name beside its
/// final one. Dropped before it lands, it takes the temporary file along:
/// left behind, a restart under another pid would never write over it.
pub(super) struct StagedMarker {
    tmp: PathBuf,
    path: PathBuf,
    landed: bool,
    /// Open, and locked, while the run is at work: see
    /// [`retire_staged_markers`].
    file: std::fs::File,
}

/// What the name of every staged marker beside `marker` begins with. The id
/// of the process that wrote it follows.
pub(super) fn staged_prefix(marker: &Path) -> std::ffi::OsString {
    let mut prefix = marker.file_name().unwrap_or_default().to_owned();
    prefix.push(".tmp-");
    prefix
}

/// Write and sync `marker` beside its final name, without putting it there.
pub(super) fn stage_marker(
    index_path: &Path,
    marker: &CommitMarker,
) -> std::io::Result<StagedMarker> {
    use std::io::Write;
    let path = marker_path(index_path);
    let bytes = serde_json::to_vec_pretty(marker)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    let mut name = staged_prefix(&path);
    name.push(std::process::id().to_string());
    let tmp = path.with_file_name(name);
    let file = std::fs::File::create(&tmp)?;
    // The file is this call's own from here on, also when a write fails.
    let staged = StagedMarker {
        tmp,
        path,
        landed: false,
        file,
    };
    let mut file = &staged.file;
    // On a file system without locks an open can't tell this file from a
    // stale one, and its own lock attempt fails too, so it leaves the file.
    let _ = file.try_lock();
    file.write_all(&bytes)?;
    file.sync_all()?;
    Ok(staged)
}

/// Remove the staged markers of runs that crashed before theirs landed.
/// Nothing reads such a file: without a marker under its final name the
/// shard opens at the generation the run would have replaced. A run at work
/// holds the lock on its own file, and that one stays, whatever process it
/// belongs to. The ids in the names can't tell: a restarted container has
/// the same ones. Only logged on failure, as for the copies: the next open
/// tries again.
pub(crate) fn retire_staged_markers(index_path: &Path) {
    let marker = marker_path(index_path);
    let dir = match marker.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    let prefix = staged_prefix(&marker);
    let report = |path: &Path, error: std::io::Error| {
        eprintln!(
            "compaction: removing stale staged markers: {}: {error}; remove them by hand",
            path.display()
        );
    };
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) => return report(dir, error),
    };
    for entry in entries {
        let path = match entry {
            Ok(entry) => entry.path(),
            Err(error) => return report(dir, error),
        };
        let name = path.file_name().unwrap_or_default();
        if !name
            .as_encoded_bytes()
            .starts_with(prefix.as_encoded_bytes())
        {
            continue;
        }
        if let Err(error) = remove_unless_locked(&path) {
            report(&path, error);
        }
    }
}

/// Remove the file at `path`, unless another open file has its lock.
fn remove_unless_locked(path: &Path) -> std::io::Result<()> {
    let file = std::fs::File::open(path)?;
    match file.try_lock() {
        Ok(()) => std::fs::remove_file(path),
        Err(std::fs::TryLockError::WouldBlock) => Ok(()),
        Err(std::fs::TryLockError::Error(error)) => Err(error),
    }
}

impl StagedMarker {
    /// Rename the marker into place and sync its directory. An error after
    /// the rename leaves it there.
    pub(super) fn land(mut self) -> std::io::Result<()> {
        std::fs::rename(&self.tmp, &self.path)?;
        self.landed = true;
        #[cfg(test)]
        if FAIL_MARKER_SYNC.with(|fail| fail.replace(false)) {
            return Err(std::io::Error::other(
                "injected directory sync failure after the marker rename",
            ));
        }
        crate::postings::fsync_parent(&self.path)
    }
}

impl Drop for StagedMarker {
    fn drop(&mut self) {
        if !self.landed {
            let _ = std::fs::remove_file(&self.tmp);
        }
    }
}

/// Stage and land `marker` at once.
#[cfg(test)]
pub(super) fn write_marker(index_path: &Path, marker: &CommitMarker) -> std::io::Result<()> {
    stage_marker(index_path, marker)?.land()
}

/// A commit marker the cutover could not write.
pub(super) struct MarkerNotWritten {
    /// The refusal the run answers.
    pub(super) status: tonic::Status,
    /// Whether a marker that may be this run's reached disk: its own, rolled
    /// back already, or one that cannot be read and stays for the open.
    pub(super) landed: bool,
}

/// Land `staged`, which holds `marker`, for a cutover that holds every
/// fence and has published nothing yet. A rename that lands before its
/// directory sync fails leaves the marker on disk; it is rolled back here,
/// before the caller lets go of its fences, since left for the open it would
/// make every Flush and seal refuse until then. Another run's marker is not
/// this run's to roll back, and one that cannot be read is left for the open.
pub(super) fn land_marker_or_roll_back(
    index_path: &Path,
    staged: StagedMarker,
    marker: &CommitMarker,
) -> Result<(), MarkerNotWritten> {
    let Err(error) = staged.land() else {
        return Ok(());
    };
    let landed = marker_on_disk(index_path, marker);
    if landed == Some(true) {
        roll_back_own_cutover(index_path);
    }
    Err(MarkerNotWritten {
        status: tonic::Status::internal(format!("write the compaction marker: {error}")),
        landed: landed != Some(false),
    })
}

/// Whether the marker on disk is `marker`: `Some(false)` when there is none
/// or it is another run's, `None` when it cannot be read.
fn marker_on_disk(index_path: &Path, marker: &CommitMarker) -> Option<bool> {
    match std::fs::read(marker_path(index_path)) {
        Ok(bytes) => Some(serde_json::to_vec_pretty(marker).is_ok_and(|ours| ours == bytes)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Some(false),
        Err(_) => None,
    }
}

#[cfg(test)]
thread_local! {
    /// Fails the next [`StagedMarker::land`] on this thread after its rename,
    /// as a directory sync that fails once the marker is in place.
    pub(super) static FAIL_MARKER_SYNC: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}
