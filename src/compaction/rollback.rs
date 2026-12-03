//! Rolling back a cutover that never committed: at open, or at once when
//! the cutover fails after its marker reached disk.

use std::collections::BTreeSet;
use std::path::Path;

use serde::Deserialize;

use crate::segments::SegmentCatalog;
use crate::wal;

use super::recovery::CommitMarker;
use super::{live_docs_backup_path, manifest_backup_path, marker_path, MARKER_FORMAT};

/// Roll back a cutover that never committed: the marker at
/// `<index path>.compact-commit` names what moved. The shard returns to
/// the generation the compaction replaced, which holds every row a Flush
/// acked, since no Flush acks until the cutover commits. Each step is
/// undone where it happened and skipped where it did not, and the marker
/// goes last, so a rollback that is itself interrupted runs again at the
/// next open. Runs when a persisted shard opens; a shard without a marker
/// is untouched. Loud on stderr; a marker it cannot read, or a state the
/// cutover cannot produce, is a hard stop rather than a guess.
pub fn recover_interrupted(index_path: &Path) {
    let path = marker_path(index_path);
    if !path.exists() {
        return;
    }
    let marker = read_marker(&path);
    restore_live_docs(index_path, &marker);
    step_done();
    if !marker.walless {
        remove_rewritten_generation(index_path, &marker);
        step_done();
    }
    roll_back_segments(index_path, &path, &marker);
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

/// Read and announce the marker; one that cannot be read, or that another
/// build's format wrote, is a hard stop.
fn read_marker(path: &Path) -> CommitMarker {
    #[derive(Deserialize)]
    struct Format {
        format: u32,
    }
    let bytes = std::fs::read(path)
        .unwrap_or_else(|error| panic!("read compaction marker {}: {error}", path.display()));
    let format = serde_json::from_slice::<Format>(&bytes)
        .unwrap_or_else(|error| unreadable(path, error))
        .format;
    if format != MARKER_FORMAT {
        panic!(
            "compaction marker {} has format {format} and this build rolls back only format \
             {MARKER_FORMAT}; a cutover was interrupted under another build and this shard must \
             not be served until an operator resolves it",
            path.display()
        );
    }
    let marker: CommitMarker =
        serde_json::from_slice(&bytes).unwrap_or_else(|error| unreadable(path, error));
    if marker.walless {
        eprintln!(
            "compaction: {} names a from-segments cutover that never committed; rolling back to \
             the manifest the cutover kept",
            path.display()
        );
    } else {
        eprintln!(
            "compaction: {} names a cutover to WAL generation {} that never committed; rolling \
             back to generation {}",
            path.display(),
            marker.new_wal_generation,
            marker.old_wal_generation
        );
    }
    marker
}

fn unreadable(path: &Path, error: serde_json::Error) -> ! {
    panic!(
        "compaction marker {} is unreadable ({error}); a cutover was interrupted and this shard \
         must not be served until an operator resolves it",
        path.display()
    )
}

/// Put back the live-docs sidecar the cutover found: a flush of the new
/// generation rewrote it for rows the rollback removes.
pub(super) fn restore_live_docs(index_path: &Path, marker: &CommitMarker) {
    let live = crate::node::live_docs_sidecar_path(index_path);
    let kept = live_docs_backup_path(index_path);
    if marker.live_docs_kept {
        // Gone once an interrupted rollback has put it back.
        if kept.exists() {
            must(
                "restore the live-docs sidecar",
                std::fs::rename(&kept, &live),
            );
        }
        // Renaming a link onto another link of the same file, as when no
        // flush ran since the cutover, leaves both names.
        if kept.exists() {
            must(
                "remove the kept live-docs sidecar",
                std::fs::remove_file(&kept),
            );
        }
    } else if live.exists() {
        must(
            "remove the live-docs sidecar the new generation wrote",
            std::fs::remove_file(&live),
        );
    }
    must("fsync", crate::postings::fsync_parent(&live));
}

fn remove_rewritten_generation(index_path: &Path, marker: &CommitMarker) {
    let new_gen = wal::gen_dir(&wal::wal_dir(index_path), marker.new_wal_generation);
    if new_gen.exists() {
        must(
            "remove the rewritten WAL generation",
            std::fs::remove_dir_all(&new_gen),
        );
        must("fsync", crate::postings::fsync_parent(&new_gen));
    }
}

/// Put back the manifest the cutover kept, then remove every segment
/// directory it does not publish: the staged outputs, and whatever the new
/// generation sealed before a commit that never came, whose ids the
/// restored epoch hands out again.
fn roll_back_segments(index_path: &Path, path: &Path, marker: &CommitMarker) {
    let root = crate::node::segments_root(index_path);
    let backup = manifest_backup_path(&root);
    if backup.exists() {
        must(
            "restore the segment set manifest",
            std::fs::rename(&backup, SegmentCatalog::manifest_path(&root)),
        );
        must("fsync", crate::postings::fsync_parent(&backup));
    } else if !publishes_the_replaced_set(&root, marker) {
        // The copy is written before the marker and removed only by the
        // commit, after the marker, or by a rollback that put it back,
        // which leaves the replaced set published and no output.
        panic!(
            "compaction rollback: {} exists but {} does not, and the live manifest is not the \
             one the cutover replaced; the on-disk state is not one the cutover protocol \
             produces — resolve by hand",
            path.display(),
            backup.display()
        );
    }
    step_done();
    remove_unpublished_segments(&root);
    step_done();
}

fn published_ids(root: &Path) -> BTreeSet<String> {
    SegmentCatalog::read_manifest(root)
        .unwrap_or_else(|error| panic!("compaction rollback: read the segment set: {error}"))
        .map(|manifest| {
            manifest
                .segments
                .into_iter()
                .map(|segment| segment.segment_id)
                .collect()
        })
        .unwrap_or_default()
}

/// Whether a rollback already put the manifest copy back.
fn publishes_the_replaced_set(root: &Path, marker: &CommitMarker) -> bool {
    let published = published_ids(root);
    marker
        .replaced_segments
        .iter()
        .all(|id| published.contains(id))
        && !marker
            .staged_segments
            .iter()
            .any(|id| published.contains(id))
}

fn remove_unpublished_segments(root: &Path) {
    let published = published_ids(root);
    let dir = root.join("segments");
    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
        Err(error) => panic!("compaction rollback: list {}: {error}", dir.display()),
    };
    let mut removed = None;
    for entry in entries {
        let entry = entry
            .unwrap_or_else(|error| panic!("compaction rollback: list {}: {error}", dir.display()));
        let name = entry.file_name();
        let Some(id) = name.to_str() else { continue };
        // A staging temporary (`.tmp-*`) is never adopted and its name is
        // never a segment id a seal could take.
        if id.starts_with('.')
            || published.contains(id)
            || !entry.file_type().is_ok_and(|kind| kind.is_dir())
        {
            continue;
        }
        eprintln!(
            "compaction: rollback removes {}, which the restored manifest does not publish",
            entry.path().display()
        );
        must(
            "remove an unpublished segment",
            std::fs::remove_dir_all(entry.path()),
        );
        removed = Some(entry.path());
    }
    if let Some(removed) = removed {
        must("fsync", crate::postings::fsync_parent(&removed));
    }
}

/// One step of a rollback is done; a test may interrupt it here.
fn step_done() {
    #[cfg(test)]
    INTERRUPT_ROLLBACK.with(|steps| match steps.get() {
        Some(left) if left <= 1 => {
            steps.set(None);
            panic!("injected interruption of the rollback");
        }
        Some(left) => steps.set(Some(left - 1)),
        None => {}
    });
}

#[cfg(test)]
thread_local! {
    /// Interrupts the next rollback on this thread, by a panic, once this
    /// many of its steps have run.
    pub(super) static INTERRUPT_ROLLBACK: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
#[path = "rollback_tests.rs"]
mod tests;
