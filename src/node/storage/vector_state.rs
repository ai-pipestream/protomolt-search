//! How a shard's vectors are stored, on disk: the empty image at the index
//! path while no sealed segment has a vector, and the manifest of the log.

use super::wal::retire_log;
use crate::node::*;

#[cfg(test)]
#[path = "vector_state_tests.rs"]
mod tests;

/// The dimension and the provider state an image was written with.
type ImageState = (Option<usize>, VectorBackendConfig);

/// What [`ShardState`] remembers of the empty image at its index path.
/// Unknown until this process has written it.
#[derive(Default)]
pub(crate) struct EmptyImage(Option<ImageState>);

impl EmptyImage {
    /// Have the empty image of `tail` at `path`. It grows with the
    /// dimension and a flush asks for it every time, so an image that is
    /// there and says the same is left as it is.
    pub(super) fn keep(&mut self, tail: &VectorIndex, path: &Path) -> Result<(), Status> {
        let state = (tail.dim_opt(), backend_config(tail)?);
        let there = probe_path_exists(path, "vector index").map_err(Status::internal)?;
        if there && self.0.as_ref() == Some(&state) {
            return Ok(());
        }
        self.0 = None;
        write_empty_image(tail, path)?;
        self.0 = Some(state);
        Ok(())
    }
}

fn write_empty_image(empty: &VectorIndex, path: &Path) -> Result<(), Status> {
    empty
        .write(path)
        .map_err(|e| e.to_string())
        .and_then(|()| crate::postings::fsync_parent(path).map_err(|e| e.to_string()))
        .map_err(|e| Status::internal(format!("write {}: {e}", path.display())))
}

/// Write the image of an empty index that takes vectors as `index` does.
pub(in crate::node) fn write_empty_image_of(
    index: &VectorIndex,
    path: &Path,
) -> Result<(), Status> {
    let Some(dim) = index.dim_opt() else {
        return Ok(());
    };
    let empty = VectorIndex::from_backend_config(dim, &backend_config(index)?)
        .map_err(|e| Status::internal(format!("empty vector index: {e}")))?;
    write_empty_image(&empty, path)
}

fn backend_config(index: &VectorIndex) -> Result<VectorBackendConfig, Status> {
    index
        .backend_config()
        .map_err(|e| Status::internal(format!("read vector backend config: {e}")))
}

impl NodeServiceImpl {
    /// Write a calibration down before the shard takes it: for the log, whose
    /// replay builds under it, and for the next start. A caller that gets the
    /// error can send the calibration again.
    pub(in crate::node) fn keep_calibration(
        &self,
        guard: &mut ShardState,
        calibrated: &VectorIndex,
        dim: usize,
    ) -> Result<(), Status> {
        if let Some(wal) = guard.wal.as_mut() {
            let config = backend_config(calibrated)?;
            let settled = wal.settle_vector_state(dim as u32, &config).map_err(|e| {
                let manifest = wal::manifest_path(wal.dir());
                Status::internal(format!("write {}: {e}", manifest.display()))
            })?;
            if !settled {
                return Err(Status::failed_precondition(format!(
                    "the log of this shard at {} holds vectors that another vector backend \
                     configuration stands for; rebuild the shard to change it",
                    wal.dir().display()
                )));
            }
        }
        let Some(path) = self.config.index_path.as_ref() else {
            return Ok(());
        };
        let provider = calibrated.as_segmented();
        let tail = provider.map_or(calibrated, SegmentedProvider::tail);
        guard.empty_image.keep(tail, path)
    }
}

/// Complete a log that does not say how its vectors are stored. Earlier
/// builds left that out when a shard got its calibration, or its first
/// vector, after a document; the files of the shard still say it.
pub(super) fn complete_log(wal: &mut WalWriter, index: Option<&VectorIndex>) -> Result<(), String> {
    let Some(index) = index else { return Ok(()) };
    let Some(dim) = index.dim_opt() else {
        return Ok(());
    };
    let config = index
        .backend_config()
        .map_err(|e| format!("read vector backend config: {e}"))?;
    match wal.settle_vector_state(dim as u32, &config) {
        // Refused only where vectors stand under a state that is complete.
        Ok(_) => Ok(()),
        Err(e) => {
            let manifest = wal::manifest_path(wal.dir());
            Err(format!("write {}: {e}", manifest.display()))
        }
    }
}

/// Have the log say how vectors of `dim` under `config` are stored, before
/// the first of them is logged. A log that cannot say it is retired like
/// one that cannot be appended to: no replay could build its vectors.
pub(in crate::node) fn settle_log_or_degrade(
    wal_slot: &mut Option<WalWriter>,
    dim: usize,
    config: &VectorBackendConfig,
) {
    let Some(wal) = wal_slot.as_mut() else { return };
    if wal.kept_rows().is_some() {
        // The vectors come from this log, which says it since they went in.
        return;
    }
    let failed = match wal.settle_vector_state(dim as u32, config) {
        // Vectors stand under a state of the same dimension: a replay
        // builds these beside them from their values, under that state.
        Ok(settled) if settled || wal.manifest().dim == dim as u32 => return,
        Ok(_) => format!("it holds vectors of dimension {}", wal.manifest().dim),
        Err(e) => e.to_string(),
    };
    let what = format!("saying how vectors of dimension {dim} are stored in");
    retire_log(wal_slot, &what, &failed);
}
