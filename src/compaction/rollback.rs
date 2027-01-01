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
/// Runs when a persisted shard opens, before the open reads its catalog;
/// without a marker it does nothing, and the open retires the copies a
/// cutover left as its last step. Loud on stderr.
///
/// Refuses, having changed nothing, when it cannot tell what the cutover
/// left: an unsettled commit, a marker it cannot check or read, a marker in
/// another build's format, a manifest copy or live manifest it cannot
/// read, or a state the cutover never leaves. The open answers that
/// refusal. From its first step on, a failure is a hard stop, and the
/// marker stays for the next open.
pub fn recover_interrupted(index_path: &Path) -> Result<(), String> {
    super::refuse_unsettled(index_path)?;
    let path = marker_path(index_path);
    if !entry_present(&path)? {
        return Ok(());
    }
    let root = crate::node::segments_root(index_path);
    let copy = manifest_backup_path(&root);
    let marker = read_marker(&path)?;
    let kept = marker
        .manifest_kept
        .then(|| read_copy(&path, &copy))
        .transpose()?;
    // The first step replaces or removes the live manifest: one the open
    // could not read, the catalog root not a directory included, refuses
    // here rather than stopping that step. A missing one does not: the
    // marker tells what the catalog had.
    SegmentCatalog::manifest_on_disk(&root).map_err(|error| {
        format!(
            "compaction marker {} names a cutover to roll back, and the live manifest cannot \
             be read: {error}",
            path.display()
        )
    })?;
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
    Ok(())
}

/// Roll back a run's own cutover, which failed past its marker, while the
/// run still holds its fences. A refusal is a hard stop here as a failure
/// partway through is: the marker and copies are the ones the run wrote.
pub(super) fn roll_back_own_cutover(index_path: &Path) {
    recover_interrupted(index_path).unwrap_or_else(|reason| panic!("{reason}"));
}

/// The copies a cutover left without a marker, for [`retire_copies`]: a
/// commit whose retire failed, an install refused before its marker, or a
/// rollback cut short past its marker left them, and nothing reads them.
/// The marker's directory is synced first, so a marker removal that has not
/// reached disk cannot come back without the copy its rollback needs. Refuses
/// while a commit is unsettled or a marker is there, or a check or sync fails.
pub(crate) fn retirable_copies(index_path: &Path) -> Result<Vec<PathBuf>, String> {
    super::refuse_unsettled(index_path)?;
    let path = marker_path(index_path);
    if entry_present(&path)? {
        return Err(format!(
            "compaction marker {} is on disk: its rollback, not a retire, settles the copies",
            path.display()
        ));
    }
    let root = crate::node::segments_root(index_path);
    let mut present = Vec::new();
    for copy in [
        live_docs_backup_path(index_path),
        manifest_backup_path(&root),
    ] {
        if entry_present(&copy)? {
            present.push(copy);
        }
    }
    if present.is_empty() {
        return Ok(present);
    }
    super::settlement::sync_marker_parent(&path).map_err(|error| {
        let dir = path
            .parent()
            .filter(|dir| !dir.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        format!(
            "compaction: sync {} before retiring copies: {error}",
            dir.display()
        )
    })?;
    Ok(present)
}

/// Remove copies [`retirable_copies`] found. The open does this last, once
/// everything it serves has opened, so a refused open leaves them.
pub(crate) fn retire_copies(copies: &[PathBuf]) {
    for copy in copies {
        retire_copy(copy);
    }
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

/// Whether anything is at `path`, a dangling link included. Only "not
/// found" is absence: any other error is a refusal naming the path.
pub(super) fn entry_present(path: &Path) -> Result<bool, String> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(format!("compaction: check for {}: {error}", path.display())),
    }
}

fn must(what: &str, result: std::io::Result<()>) {
    if let Err(error) = result {
        panic!("compaction rollback: {what}: {error}");
    }
}

/// Whether the file or directory a cutover leaves at `path` is there,
/// following links (a shard directory may be a link to another disk).
/// Only "not found" with no entry at the path is absence. A stat error, a
/// link whose target is missing, or an entry of the other kind stops the
/// rollback: skipping the step would leave the new generation's state in
/// place under the old one's.
fn left_behind(what: &str, path: &Path, directory: bool) -> bool {
    match std::fs::metadata(path) {
        Ok(entry) if entry.is_dir() == directory => true,
        Ok(_) => panic!(
            "compaction rollback: {what}: {} is not a {}",
            path.display(),
            if directory { "directory" } else { "file" }
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            if std::fs::symlink_metadata(path).is_ok() {
                panic!(
                    "compaction rollback: {what}: {} is a link to a missing target",
                    path.display()
                );
            }
            false
        }
        Err(error) => panic!("compaction rollback: {what}: {}: {error}", path.display()),
    }
}

/// Read the marker; one that cannot be read, or that another build's
/// format wrote, is refused.
fn read_marker(path: &Path) -> Result<CommitMarker, String> {
    let bytes = std::fs::read(path)
        .map_err(|error| format!("read compaction marker {}: {error}", path.display()))?;
    parse_marker(path, &bytes)
}

/// The marker in `bytes`, which are the text of `path`.
pub(super) fn parse_marker(path: &Path, bytes: &[u8]) -> Result<CommitMarker, String> {
    #[derive(Deserialize)]
    struct Format {
        format: u32,
    }
    let format = serde_json::from_slice::<Format>(bytes)
        .map_err(|error| unreadable(path, error))?
        .format;
    if format != MARKER_FORMAT {
        return Err(format!(
            "compaction marker {} has format {format} and this build rolls back only format \
             {MARKER_FORMAT}; a cutover was interrupted under another build and this shard must \
             not be served until an operator resolves it",
            path.display()
        ));
    }
    serde_json::from_slice(bytes).map_err(|error| unreadable(path, error))
}

/// The manifest copy the marker's cutover kept, as bytes and parsed, read
/// before anything changes. The copy is written before the marker and
/// removed only after it, so a marker that names a copy without one that
/// parses is a state the cutover never leaves, and refused.
fn read_copy(marker: &Path, copy: &Path) -> Result<(Vec<u8>, SegmentSetManifest), String> {
    let bytes = match std::fs::read(copy) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(impossible(marker, format!("{} does not", copy.display())))
        }
        Err(error) => {
            return Err(format!(
                "compaction rollback: {} names the manifest copy {}, which cannot be read: {error}",
                marker.display(),
                copy.display()
            ))
        }
    };
    match SegmentCatalog::parse_manifest(&bytes) {
        Ok(manifest) => Ok((bytes, manifest)),
        Err(error) => Err(impossible(
            marker,
            format!("{} does not parse ({error})", copy.display()),
        )),
    }
}

fn impossible(marker: &Path, copy_state: String) -> String {
    format!(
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

fn unreadable(path: &Path, error: serde_json::Error) -> String {
    format!(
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
        if left_behind("find the kept live-docs sidecar", &kept, false) {
            must(
                "restore the live-docs sidecar",
                std::fs::rename(&kept, &live),
            );
        }
        // Renaming a link onto another link of the same file, as when no
        // flush ran since the cutover, leaves both names.
        if left_behind("find the kept live-docs sidecar", &kept, false) {
            must(
                "remove the kept live-docs sidecar",
                std::fs::remove_file(&kept),
            );
        }
    } else if left_behind("find the live-docs sidecar", &live, false) {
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
    if left_behind("find the rewritten WAL generation", &new_gen, true) {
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
    if left_behind("find the directory to sync", dir, true) {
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
