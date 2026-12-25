//! What a cutover puts on disk before it takes the shard's write lock: the
//! copies a rollback restores, and the commit marker that names them,
//! synced beside its final name. Under the lock the cutover checks that the
//! copies still match and lands the marker, so readers do not wait for the
//! syncs made here.

use std::os::unix::fs::MetadataExt;

use super::recovery::{
    keep_live_docs, keep_manifest, land_marker_or_roll_back, stage_marker, CommitMarker,
    MarkerNotWritten, StagedMarker,
};
use super::*;
use crate::segments::SegmentSetManifest;

/// Copies of the files a rollback restores.
pub(super) struct KeptInputs {
    index_path: PathBuf,
    live_docs: bool,
    manifest: Option<SegmentSetManifest>,
}

impl KeptInputs {
    /// Copy the live-docs sidecar and the segment-set manifest as they are
    /// now. The caller holds the mutation gate and the seal lock, so no
    /// write or seal changes them; see [`Self::are_current`] for what still
    /// can.
    pub(super) fn copy(index_path: &Path) -> Result<Self, Status> {
        let live_docs = keep_live_docs(index_path)
            .map_err(|e| Status::internal(format!("keep the live-docs sidecar: {e}")))?;
        let manifest =
            keep_manifest(&crate::node::segments_root(index_path)).map_err(Status::internal)?;
        Ok(Self {
            index_path: index_path.to_owned(),
            live_docs,
            manifest,
        })
    }

    /// Whether there was a live-docs sidecar to keep.
    pub(super) fn live_docs(&self) -> bool {
        self.live_docs
    }

    /// The manifest kept, `None` when the catalog had published none.
    pub(super) fn manifest(&self) -> Option<&SegmentSetManifest> {
        self.manifest.as_ref()
    }

    /// Whether the copies are still what a rollback has to restore. A flush
    /// that was past its seal when the cutover took the seal lock replaces
    /// the live-docs sidecar after the copy, with deletes it then reports
    /// durable, and a rollback to the older copy would bring those rows
    /// back. Call it under the write lock, which every such flush needs.
    fn are_current(&self) -> Result<bool, Status> {
        let live = crate::node::live_docs_sidecar_path(&self.index_path);
        let kept = live_docs_backup_path(&self.index_path);
        // The copy is a hard link and a flush replaces the sidecar by
        // rename, so an unchanged sidecar is the same file.
        let live_docs_current = match (file_id(&live)?, self.live_docs) {
            (Some(live), true) => file_id(&kept)? == Some(live),
            (None, false) => true,
            _ => false,
        };
        let manifest = SegmentCatalog::read_manifest(&crate::node::segments_root(&self.index_path))
            .map_err(Status::internal)?;
        Ok(live_docs_current && manifest == self.manifest)
    }
}

/// The device and inode at `path`, `None` when nothing is there.
fn file_id(path: &Path) -> Result<Option<(u64, u64)>, Status> {
    match std::fs::symlink_metadata(path) {
        Ok(found) => Ok(Some((found.dev(), found.ino()))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(Status::internal(format!(
            "check {} before the cutover: {error}",
            path.display()
        ))),
    }
}

/// A cutover's rollback inputs and its commit marker, ready to land.
pub(super) struct StagedCommit {
    kept: KeptInputs,
    marker: CommitMarker,
    file: StagedMarker,
}

impl StagedCommit {
    /// Write and sync `marker`, which names `kept`, beside its final name.
    pub(super) fn new(kept: KeptInputs, marker: CommitMarker) -> Result<Self, Status> {
        let file = stage_marker(&kept.index_path, &marker)
            .map_err(|e| Status::internal(format!("write the compaction marker: {e}")))?;
        Ok(Self { kept, marker, file })
    }

    /// Whether the copies are still what a rollback has to restore; the
    /// caller holds the write lock. When they are not, prepare the cutover
    /// again.
    pub(super) fn is_current(&self) -> Result<bool, Status> {
        self.kept.are_current()
    }

    /// Move the marker into place, under every fence of the cutover.
    pub(super) fn land(self) -> Result<CommitMarker, MarkerNotWritten> {
        land_marker_or_roll_back(&self.kept.index_path, self.file, &self.marker)?;
        Ok(self.marker)
    }
}
