//! Replace a validated segment catalog while its publication lock is held.

use super::segment_prepare::{PreparedSegments, SegmentPaths};
use super::swap::{self, DecidedImage};
use crate::node::*;

/// An image that a shard gets.
pub(super) struct Image<'a> {
    pub(super) prepared: PreparedSegments,
    /// The first log that the shard names with it.
    pub(super) first_log_id: String,
    /// Where the files are that `prepared` has open.
    pub(super) staged: &'a Path,
}

/// Give the shard the `image`. Returns its vectors and documents.
pub(super) fn install(
    service: &NodeServiceImpl,
    guard: &mut ShardState,
    image: Image<'_>,
    path: &Path,
) -> Result<(u64, u64), Status> {
    let log = start_log(service, guard, &image)
        .map_err(|e| Status::internal(format!("wal rotate: {e}")))?;
    let Image {
        prepared, staged, ..
    } = image;
    // Its files are about to move.
    drop(prepared);
    let image = DecidedImage::decide(staged, path)
        .map_err(|e| Status::internal(format!("decide for {}: {e}", staged.display())))?;
    put_in_place(service, guard, image, log, path).inspect_err(|error| {
        // This process still serves the old image. Its next start has the new
        // one, without a row that would be written until then.
        guard.half_installed = Some(error.message().to_string());
    })
}

/// The log that the shard has from this image on, beside it. The one it has now
/// is on the disk up to its end.
fn start_log(
    service: &NodeServiceImpl,
    guard: &mut ShardState,
    image: &Image<'_>,
) -> std::io::Result<Option<WalWriter>> {
    let Some(serving) = guard.wal.as_mut() else {
        return Ok(None);
    };
    serving.flush()?;
    let logs = swap::staged_log(image.staged);
    let mut previous = serving.manifest().clone();
    previous.first_log_id = image.first_log_id.clone();
    let log = image
        .prepared
        .start_log(&previous, &service.config, &logs)?;
    swap::sync_directories(&logs)?;
    crate::postings::fsync_parent(&logs)?;
    Ok(Some(log))
}

fn put_in_place(
    service: &NodeServiceImpl,
    guard: &mut ShardState,
    image: DecidedImage,
    log: Option<WalWriter>,
    path: &Path,
) -> Result<(u64, u64), Status> {
    let failed = |e: std::io::Error| Status::internal(format!("install segment generation: {e}"));
    image.put_in_place().map_err(failed)?;
    let prepared = PreparedSegments::open(&service.config, &SegmentPaths::installed(path))?;
    let log = log.map(|mut log| {
        let place = wal::gen_dir(&wal::wal_dir(path), log.generation());
        log.relocate(place).map(|()| log)
    });
    let log = log.transpose().map_err(failed)?;
    image.end().map_err(failed)?;
    let counts = prepared.activate(guard);
    guard.wal = log;
    Ok(counts)
}
