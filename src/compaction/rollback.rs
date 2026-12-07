//! Rolling back a cutover that never committed: at open, or in the
//! install that wrote the marker when it fails past it.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::segments::{SegmentCatalog, SegmentSetManifest};
use crate::wal;

use super::recovery::CommitMarker;
use super::{live_docs_backup_path, manifest_backup_path, marker_path, MARKER_FORMAT};

/// Roll back a cutover that never committed: the marker at
/// `<index path>.compact-commit` names what moved. The shard returns to
/// the generation the compaction replaced, which holds every row a Flush
/// acked: no Flush acks, and no WAL read serves a record, while a cutover
/// is pending or while a marker is on disk without one. Every step can run
/// again (the manifest is rewritten from the copy, or stays removed where
/// the cutover found none, and the other steps skip what is already
/// undone), and the marker goes last but for the copy, so a rollback that
/// is itself interrupted runs again at the next open.
/// Runs when a persisted shard opens; a shard without a marker only loses
/// the copies a cutover left behind. Loud on stderr; a marker it cannot read,
/// or a state the cutover cannot produce, is a hard stop that changes
/// nothing.
pub fn recover_interrupted(index_path: &Path) {
    let path = marker_path(index_path);
    let root = crate::node::segments_root(index_path);
    let copy = manifest_backup_path(&root);
    super::refuse_unsettled(index_path).unwrap_or_else(|reason| panic!("{reason}"));
    if !entry_present(&path) {
        let sidecar = live_docs_backup_path(index_path);
        let leftovers = [copy, sidecar].map(|path| (entry_present(&path), path));
        if leftovers.iter().any(|(present, _)| *present) {
            must(
                "sync the marker directory before retiring copies",
                super::settlement::sync_marker_parent(&path),
            );
            for (present, leftover) in leftovers {
                if present {
                    retire_copy(&leftover);
                }
            }
        }
        return;
    }
    let marker = read_marker(&path);
    let kept = marker.manifest_kept.then(|| read_copy(&path, &copy));
    announce(&path, &marker);
    restore_manifest(&root, kept.as_ref().map(|(bytes, _)| bytes.as_slice()));
    step_done();
    remove_unpublished_segments(&root, kept.as_ref().map(|(_, manifest)| manifest));
    step_done();
    restore_live_docs(index_path, &marker);
    step_done();
    if !marker.walless {
        remove_rewritten_generation(index_path, &marker);
        step_done();
    }
    must(
        "settle rollback",
        super::settlement::Settlement::default().finish(index_path, &marker),
    );
    step_done();
    if kept.is_some() {
        retire_copy(&copy);
    }
    eprintln!(
        "compaction: rolled back; the work directory {} was left for inspection and a retry \
         refuses it until it is removed",
        marker.work_dir.display()
    );
}

/// Remove a copy no marker names. Only logged on failure: the next open
/// removes it, and the next cutover writes its own over it.
fn retire_copy(copy: &Path) {
    if let Err(error) = std::fs::remove_file(copy) {
        eprintln!(
            "compaction: removing {} failed ({error}); remove it by hand",
            copy.display()
        );
    }
}

fn entry_present(path: &Path) -> bool {
    match std::fs::symlink_metadata(path) {
        Ok(_) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => panic!("compaction rollback: check for {}: {error}", path.display()),
    }
}

fn must(what: &str, result: std::io::Result<()>) {
    if let Err(error) = result {
        panic!("compaction rollback: {what}: {error}");
    }
}

/// Read the marker; one that cannot be read, or that another build's
/// format wrote, is a hard stop.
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
    serde_json::from_slice(&bytes).unwrap_or_else(|error| unreadable(path, error))
}

/// The manifest copy the marker's cutover kept, as bytes and parsed, read
/// before anything changes. The copy is written before the marker and
/// removed only after it, so a marker that names a copy without one that
/// parses is a state the cutover never leaves, and a hard stop.
fn read_copy(marker: &Path, copy: &Path) -> (Vec<u8>, SegmentSetManifest) {
    let bytes = match std::fs::read(copy) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            impossible(marker, format!("{} does not", copy.display()))
        }
        Err(error) => panic!("compaction rollback: read {}: {error}", copy.display()),
    };
    match SegmentCatalog::parse_manifest(&bytes) {
        Ok(manifest) => (bytes, manifest),
        Err(error) => impossible(
            marker,
            format!("{} does not parse ({error})", copy.display()),
        ),
    }
}

fn impossible(marker: &Path, copy_state: String) -> ! {
    panic!(
        "compaction rollback: {} exists but {copy_state}; the on-disk state is not one the \
         cutover protocol produces — resolve by hand",
        marker.display()
    )
}

fn announce(path: &Path, marker: &CommitMarker) {
    if marker.walless {
        eprintln!(
            "compaction: {} names a from-segments cutover that never committed; rolling back to \
             the catalog the cutover found",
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
fn restore_live_docs(index_path: &Path, marker: &CommitMarker) {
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
    let wal_dir = wal::wal_dir(index_path);
    let new_gen = wal::gen_dir(&wal_dir, marker.new_wal_generation);
    if new_gen.exists() {
        must(
            "remove the rewritten WAL generation",
            std::fs::remove_dir_all(&new_gen),
        );
    }
    sync_dir(&wal_dir);
}

/// Return the live manifest to what the cutover found. The kept copy's
/// bytes are written over it, and the copy stays until the marker is gone,
/// so a rollback cut short finds it again. Without a copy the catalog had
/// published no manifest, and the one the cutover published is removed:
/// the serving catalog still expects none, and refuses to publish over a
/// manifest it never wrote.
fn restore_manifest(root: &Path, kept: Option<&[u8]>) {
    use std::io::Write;
    let live = SegmentCatalog::manifest_path(root);
    let Some(kept) = kept else {
        match std::fs::remove_file(&live) {
            // Not published yet, or a rollback cut short removed it.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            removed => must("remove the manifest the cutover published", removed),
        }
        sync_dir(root);
        return;
    };
    let mut tmp = live.clone().into_os_string();
    tmp.push(".rollback");
    let tmp = PathBuf::from(tmp);
    must(
        "write the kept manifest",
        std::fs::File::create(&tmp)
            .and_then(|mut file| file.write_all(kept).and_then(|()| file.sync_all())),
    );
    must(
        "restore the segment set manifest",
        std::fs::rename(&tmp, &live),
    );
    must("fsync", crate::postings::fsync_parent(&live));
}

/// Remove every segment directory the restored manifest does not publish:
/// the staged outputs, whatever the new generation sealed before a commit
/// that never came (the restored epoch hands those ids out again), and
/// staging temporaries. The set comes from the copy the rollback wrote
/// back, not from a fresh read of the disk, which could mistake a manifest
/// it fails to stat for none; a catalog restored to no manifest publishes
/// nothing.
fn remove_unpublished_segments(root: &Path, restored: Option<&SegmentSetManifest>) {
    let published: BTreeSet<&str> = restored
        .iter()
        .flat_map(|manifest| &manifest.segments)
        .map(|segment| segment.segment_id.as_str())
        .collect();
    let dir = root.join("segments");
    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
        Err(error) => panic!("compaction rollback: list {}: {error}", dir.display()),
    };
    for entry in entries {
        let entry = entry
            .unwrap_or_else(|error| panic!("compaction rollback: list {}: {error}", dir.display()));
        let published = entry
            .file_name()
            .to_str()
            .is_some_and(|id| published.contains(id));
        if published || !entry_is_dir(&entry) {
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
    }
    sync_dir(&dir);
}

/// Whether a `segments/` entry is a directory. An entry whose type cannot
/// be read stops the rollback: skipping it would leave an unpublished
/// segment on disk, and the next seal that hands out its id would refuse.
fn entry_is_dir(entry: &std::fs::DirEntry) -> bool {
    let kind = || {
        #[cfg(test)]
        if FAIL_ENTRY_TYPE.with(std::cell::Cell::take) {
            return Err(std::io::Error::other("injected failure"));
        }
        entry.file_type()
    };
    kind()
        .unwrap_or_else(|error| {
            panic!(
                "compaction rollback: read the type of {}: {error}",
                entry.path().display()
            )
        })
        .is_dir()
}

/// Sync `dir` itself when it exists, so the removals in it are durable
/// whether this run or an interrupted one made them.
fn sync_dir(dir: &Path) {
    if dir.is_dir() {
        // `fsync_parent` syncs the directory that holds its argument.
        must("fsync", crate::postings::fsync_parent(&dir.join("entry")));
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

    /// Fails the next read of a `segments/` entry's type on this thread.
    static FAIL_ENTRY_TYPE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
#[path = "rollback_tests.rs"]
mod tests;
