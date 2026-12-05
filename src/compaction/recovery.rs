//! The commit marker of a cutover, what the cutover keeps for a rollback,
//! and the commit that retires it.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::segments::{SegmentCatalog, SegmentSetManifest};

use super::rollback::recover_interrupted;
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
/// closing flush commits it once the images are on disk, and while that
/// fails every later `Flush` retries.
#[derive(Debug)]
pub(crate) struct PendingCommit {
    pub(super) index_path: PathBuf,
    pub(super) marker: CommitMarker,
    /// Set once this commit has removed the marker, so a retry after a
    /// failed directory sync only syncs.
    pub(super) marker_removed: bool,
}

impl PendingCommit {
    /// Commit: remove the marker (the commit point, fsynced), then retire
    /// what the marker lists. An error leaves the commit to retry: the
    /// marker is still on disk, or its removal is not yet durable, so the
    /// next open could still roll the cutover back. Retirement failures are
    /// logged, not returned — the commit already happened and nothing that
    /// remains can be mistaken for live state.
    pub(crate) fn complete(&mut self) -> std::io::Result<()> {
        self.remove_marker()?;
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

    /// Remove the marker and sync its directory: the commit point. A
    /// marker that is gone although this commit never removed it leaves no
    /// way to tell what is live, so the commit refuses rather than retire
    /// what a rollback may have made live again. The retry after a failed
    /// sync relies on the filesystem failing a sync again while the
    /// removal is not durable, as a journaling filesystem does.
    fn remove_marker(&mut self) -> std::io::Result<()> {
        let path = marker_path(&self.index_path);
        if !self.marker_removed {
            #[cfg(test)]
            injected(CommitFault::Removal)?;
            std::fs::remove_file(&path).map_err(|error| {
                let remedy = if error.kind() == std::io::ErrorKind::NotFound {
                    "; it went missing before this cutover committed, so the cutover cannot \
                     commit: reopen the shard, which serves what is on disk"
                } else {
                    ""
                };
                std::io::Error::new(
                    error.kind(),
                    format!(
                        "remove the commit marker {}: {error}{remedy}",
                        path.display()
                    ),
                )
            })?;
            self.marker_removed = true;
        }
        #[cfg(test)]
        injected(CommitFault::DirectorySync)?;
        crate::postings::fsync_parent(&path)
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
/// Only a manifest that is not there counts as none, since the rollback of
/// a marker that records none removes whatever manifest is on disk and
/// every segment; any other error reading it refuses the cutover.
pub(super) fn keep_manifest(root: &Path) -> Result<Option<SegmentSetManifest>, String> {
    let live = SegmentCatalog::manifest_path(root);
    let bytes = match std::fs::read(&live) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("read the segment set {}: {error}", live.display())),
    };
    let manifest = SegmentCatalog::parse_manifest(&bytes)
        .map_err(|error| format!("{}: {error}", live.display()))?;
    crate::segments::write_manifest_file(&manifest_backup_path(root), &manifest)?;
    Ok(Some(manifest))
}

/// A test's injected failure at `step`, once, when one is armed there.
#[cfg(test)]
fn injected(step: CommitFault) -> std::io::Result<()> {
    if FAIL_COMMIT.with(|fail| fail.get() == Some(step)) {
        FAIL_COMMIT.with(|fail| fail.set(None));
        return Err(std::io::Error::other(format!(
            "injected commit failure at {step:?}"
        )));
    }
    Ok(())
}

/// Where a test fails the next commit on its thread.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CommitFault {
    /// The marker's removal fails and the marker stays.
    Removal,
    /// The removal lands and the directory sync after it fails.
    DirectorySync,
}

#[cfg(test)]
thread_local! {
    /// Fails the next [`PendingCommit::complete`] on this thread at the given step.
    pub(super) static FAIL_COMMIT: std::cell::Cell<Option<CommitFault>> =
        const { std::cell::Cell::new(None) };
}

pub(super) fn write_marker(index_path: &Path, marker: &CommitMarker) -> std::io::Result<()> {
    use std::io::Write;
    let path = marker_path(index_path);
    let bytes = serde_json::to_vec_pretty(marker)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(format!(".tmp-{}", std::process::id()));
    let tmp = PathBuf::from(tmp);
    let mut file = std::fs::File::create(&tmp)?;
    let written = file.write_all(&bytes).and_then(|()| file.sync_all());
    drop(file);
    if let Err(error) = written.and_then(|()| std::fs::rename(&tmp, &path)) {
        // The temporary file is this call's own; left behind, a restart
        // under another pid would never write over it.
        let _ = std::fs::remove_file(&tmp);
        return Err(error);
    }
    #[cfg(test)]
    if FAIL_MARKER_SYNC.with(|fail| fail.replace(false)) {
        return Err(std::io::Error::other(
            "injected directory sync failure after the marker rename",
        ));
    }
    crate::postings::fsync_parent(&path)
}

/// A commit marker the cutover could not write.
pub(super) struct MarkerNotWritten {
    /// The refusal the run answers.
    pub(super) status: tonic::Status,
    /// Whether a marker that may be this run's reached disk: its own, rolled
    /// back already, or one that cannot be read and stays for the open.
    pub(super) landed: bool,
}

/// Write `marker` for a cutover that holds every fence and has published
/// nothing yet. A rename that lands before its directory sync fails leaves
/// the marker on disk; it is rolled back here, before the caller lets go of
/// its fences, since left for the open it would make every Flush and seal
/// refuse until then. Another run's marker is not this run's to roll back,
/// and one that cannot be read is left for the open.
pub(super) fn write_marker_or_roll_back(
    index_path: &Path,
    marker: &CommitMarker,
) -> Result<(), MarkerNotWritten> {
    let Err(error) = write_marker(index_path, marker) else {
        return Ok(());
    };
    let landed = marker_on_disk(index_path, marker);
    if landed == Some(true) {
        recover_interrupted(index_path);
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
    /// Fails the next [`write_marker`] on this thread after its rename, as a
    /// directory sync that fails once the marker is in place.
    pub(super) static FAIL_MARKER_SYNC: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}
