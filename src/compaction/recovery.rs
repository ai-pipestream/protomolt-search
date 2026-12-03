//! The commit marker of a cutover and the recovery of an interrupted one.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::segments::{SegmentCatalog, SegmentSetManifest};
use crate::wal;

use super::{manifest_backup_path, marker_path, MARKER_FORMAT};

/// The on-disk commit marker (`<index path>.compact-commit`): written
/// and fsynced before the cutover renames anything, removed by the
/// closing flush. Its presence at open is the evidence of an
/// interrupted cutover, and everything a rollback needs is in it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct CommitMarker {
    pub(super) format: u32,
    pub(super) old_wal_generation: u64,
    pub(super) new_wal_generation: u64,
    /// The from-segments path (a catalog without a WAL) writes no
    /// rewritten generation: both generations above are 0 and a rollback
    /// removes no log.
    #[serde(default)]
    pub(super) walless: bool,
    pub(super) work_dir: PathBuf,
    /// The outputs staged under the catalog and the inputs they
    /// replace, by id.
    pub(super) staged_segments: Vec<String>,
    pub(super) replaced_segments: Vec<String>,
}

/// A cutover that has swapped state and files but not yet run its
/// closing flush. `Flush` completes it after the images are on disk.
#[derive(Debug)]
pub(crate) struct PendingCommit {
    pub(super) index_path: PathBuf,
    pub(super) marker: CommitMarker,
}

impl PendingCommit {
    /// Commit: remove the marker (the commit point, fsynced), then retire
    /// what the marker lists. Retirement failures are logged, not
    /// returned — the commit already happened and nothing that remains
    /// can be mistaken for live state.
    pub(crate) fn complete(self) -> std::io::Result<()> {
        let path = marker_path(&self.index_path);
        std::fs::remove_file(&path)?;
        crate::postings::fsync_parent(&path)?;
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
        Ok(())
    }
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
/// its fences, since at a later open the manifest copy it names would drop
/// every seal made since. Another run's marker is not this run's to roll
/// back, and one that cannot be read is left for the open.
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

/// Roll back a cutover whose closing flush never ran: the marker at
/// `<index path>.compact-commit` names what moved. Every rename the
/// cutover makes is undone in reverse where it happened and skipped
/// where it did not, so any crash point recovers to the generation the
/// compaction replaced — which lost nothing that was ever flushed, the
/// product's durability point. Runs when a persisted shard opens; a
/// shard without a marker is untouched. Loud on stderr; a marker it cannot read is a hard stop
/// rather than a guess.
pub fn recover_interrupted(index_path: &Path) {
    let path = marker_path(index_path);
    if !path.exists() {
        return;
    }
    let marker = read_marker(&path);
    roll_back_segments(index_path, &path, &marker);
    if !marker.walless {
        let new_gen = wal::gen_dir(&wal::wal_dir(index_path), marker.new_wal_generation);
        if new_gen.exists() {
            must(
                "remove the rewritten WAL generation",
                std::fs::remove_dir_all(&new_gen),
            );
        }
    }
    must("remove the marker", std::fs::remove_file(&path));
    must("fsync", crate::postings::fsync_parent(&path));
    eprintln!(
        "compaction: rolled back; the work directory {} was left for inspection and a retry \
         refuses it until it is removed",
        marker.work_dir.display()
    );
}

fn must(what: &str, result: std::io::Result<()>) {
    if let Err(error) = result {
        panic!("compaction rollback: {what}: {error}");
    }
}

/// Read and announce the marker; one that cannot be read is a hard stop.
fn read_marker(path: &Path) -> CommitMarker {
    let bytes = std::fs::read(path)
        .unwrap_or_else(|error| panic!("read compaction marker {}: {error}", path.display()));
    let marker: CommitMarker = serde_json::from_slice(&bytes).unwrap_or_else(|error| {
        panic!(
            "compaction marker {} is unreadable ({error}); a cutover was interrupted and this \
             shard must not be served until an operator resolves it",
            path.display()
        )
    });
    if marker.format != MARKER_FORMAT {
        panic!(
            "compaction marker {} has format {}, expected {MARKER_FORMAT}",
            path.display(),
            marker.format
        );
    }
    if marker.walless {
        eprintln!(
            "compaction: {} names a from-segments cutover that never reached its closing \
             flush; rolling back to the manifest the cutover kept",
            path.display()
        );
    } else {
        eprintln!(
            "compaction: {} names a cutover to WAL generation {} that never reached its closing \
             flush; rolling back to generation {}",
            path.display(),
            marker.new_wal_generation,
            marker.old_wal_generation
        );
    }
    marker
}

fn roll_back_segments(index_path: &Path, path: &Path, marker: &CommitMarker) {
    let root = crate::node::segments_root(index_path);
    let backup = manifest_backup_path(&root);
    let manifest = SegmentCatalog::manifest_path(&root);
    if backup.exists() && copies_no_manifest(&manifest, &backup) {
        // Restoring would publish a manifest the catalog never had.
        must(
            "remove the segment set manifest copy",
            std::fs::remove_file(&backup),
        );
    } else if backup.exists() {
        must(
            "restore the segment set manifest",
            std::fs::rename(&backup, &manifest),
        );
    } else if !marker.staged_segments.is_empty() {
        // The backup is written before the marker and removed only
        // by the commit, which removes the marker first: a marker
        // without a backup is a state the protocol cannot produce.
        panic!(
            "compaction rollback: {} exists but {} does not; the on-disk state is not one \
             the cutover protocol produces — resolve by hand",
            path.display(),
            backup.display()
        );
    }
    for id in &marker.staged_segments {
        let dir = SegmentCatalog::segment_dir(&root, id);
        if dir.exists() {
            must("remove a staged segment", std::fs::remove_dir_all(&dir));
        }
    }
}

/// Whether `backup` stands for a catalog that had no manifest: the cutover
/// copies a missing manifest as the default one, and only its publication
/// would have put a manifest in place since. Any doubt restores the copy.
fn copies_no_manifest(manifest: &Path, backup: &Path) -> bool {
    let absent = manifest.try_exists().is_ok_and(|exists| !exists);
    absent
        && std::fs::read(backup)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<SegmentSetManifest>(&bytes).ok())
            .is_some_and(|copy| copy == SegmentSetManifest::default())
}
