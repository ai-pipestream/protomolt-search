//! The live-docs sidecar a cutover keeps comes back on a rollback, however
//! far the new generation got.

use std::path::PathBuf;

use super::super::recovery::keep_live_docs;
use super::*;

/// A shard directory with a sidecar holding `bytes`, or none.
fn shard_with_sidecar(label: &str, bytes: Option<&[u8]>) -> PathBuf {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "psearch-keep-live-{label}-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let index_path = dir.join("shard.tv");
    if let Some(bytes) = bytes {
        std::fs::write(crate::node::live_docs_sidecar_path(&index_path), bytes).unwrap();
    }
    index_path
}

/// A flush's sidecar write: a new file renamed over the old one.
fn flush_sidecar(index_path: &Path, bytes: &[u8]) {
    let live = crate::node::live_docs_sidecar_path(index_path);
    let mut tmp = live.clone().into_os_string();
    tmp.push(".tmp");
    std::fs::write(&tmp, bytes).unwrap();
    std::fs::rename(&tmp, &live).unwrap();
}

fn marker(live_docs_kept: bool) -> CommitMarker {
    CommitMarker {
        format: MARKER_FORMAT,
        old_wal_generation: 0,
        new_wal_generation: 0,
        walless: true,
        work_dir: PathBuf::new(),
        staged_segments: Vec::new(),
        replaced_segments: Vec::new(),
        live_docs_kept,
        manifest_kept: true,
    }
}

fn sidecar(index_path: &Path) -> Option<Vec<u8>> {
    std::fs::read(crate::node::live_docs_sidecar_path(index_path)).ok()
}

#[test]
fn a_rollback_restores_the_kept_sidecar_and_leaves_no_copy() {
    for flushes in [0, 1, 2] {
        let index_path = shard_with_sidecar("kept", Some(b"before"));
        assert!(keep_live_docs(&index_path).unwrap());
        for flush in 0..flushes {
            flush_sidecar(&index_path, format!("after {flush}").as_bytes());
        }
        restore_live_docs(&index_path, &marker(true));
        assert_eq!(sidecar(&index_path).as_deref(), Some(&b"before"[..]));
        assert!(!live_docs_backup_path(&index_path).exists());
        // A rollback interrupted after the restore runs it again.
        restore_live_docs(&index_path, &marker(true));
        assert_eq!(sidecar(&index_path).as_deref(), Some(&b"before"[..]));
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    }
}

#[test]
fn a_rollback_removes_a_sidecar_the_cutover_did_not_find() {
    let index_path = shard_with_sidecar("none", None);
    assert!(!keep_live_docs(&index_path).unwrap());
    flush_sidecar(&index_path, b"after");
    restore_live_docs(&index_path, &marker(false));
    assert_eq!(sidecar(&index_path), None);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

#[test]
fn keeping_replaces_a_copy_an_earlier_commit_left() {
    let index_path = shard_with_sidecar("stale", Some(b"current"));
    std::fs::write(live_docs_backup_path(&index_path), b"stale").unwrap();
    assert!(keep_live_docs(&index_path).unwrap());
    flush_sidecar(&index_path, b"after");
    restore_live_docs(&index_path, &marker(true));
    assert_eq!(sidecar(&index_path).as_deref(), Some(&b"current"[..]));
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

/// A published segment without artifacts: the sweep reads only its id.
fn published(id: &str) -> crate::segments::SegmentMetadata {
    let artifact = crate::segments::absent_artifact;
    crate::segments::SegmentMetadata {
        segment_id: id.into(),
        generation: 1,
        base_label: 0,
        rows: 1,
        live_rows: 1,
        backend_kind: String::new(),
        scoring_fingerprint: String::new(),
        analysis_fingerprints: Vec::new(),
        document_count: 1,
        total_document_length: 1,
        vector: artifact(),
        exact_vectors: artifact(),
        multi_res: None,
        bm25: artifact(),
        live_docs: artifact(),
        summary: None,
        parents_colocated: false,
    }
}

/// The sweep keeps what the manifest the rollback restored publishes, and
/// removes the rest, whatever a read of the disk would answer: here there
/// is no manifest on disk to read, which a sweep that read it would take
/// for a catalog that publishes nothing.
#[test]
fn the_sweep_keeps_what_the_restored_manifest_publishes() {
    let index_path = shard_with_sidecar("sweep", None);
    let root = crate::node::segments_root(&index_path);
    for id in ["seg-00000001", "cmp-000001-0000"] {
        std::fs::create_dir_all(SegmentCatalog::segment_dir(&root, id)).unwrap();
    }
    let restored = crate::segments::SegmentSetManifest {
        segments: vec![published("seg-00000001")],
        ..Default::default()
    };
    assert!(!SegmentCatalog::manifest_path(&root).exists());
    remove_unpublished_segments(&root, Some(&restored));
    assert!(SegmentCatalog::segment_dir(&root, "seg-00000001").is_dir());
    assert!(!SegmentCatalog::segment_dir(&root, "cmp-000001-0000").exists());
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

/// A marker from another build's format is refused by its format, before
/// the fields this build's rollback needs are read.
#[test]
fn a_marker_of_another_format_is_refused_by_its_format() {
    let index_path = shard_with_sidecar("format", Some(b"before"));
    let older = serde_json::json!({
        "format": 2,
        "old_wal_generation": 0,
        "new_wal_generation": 0,
        "walless": true,
        "work_dir": index_path.with_extension("work"),
        "staged_segments": [],
        "replaced_segments": [],
        "live_docs_kept": true,
    });
    std::fs::write(marker_path(&index_path), older.to_string()).unwrap();
    let message = recover_interrupted(&index_path).unwrap_err();
    assert!(
        message.contains("has format 2 and this build rolls back only format"),
        "{message}"
    );
    assert!(marker_path(&index_path).is_file());
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

/// A manifest copy that does not parse stops the rollback before it
/// writes anything over the live manifest.
#[test]
fn a_manifest_copy_that_does_not_parse_stops_the_rollback_before_any_change() {
    let index_path = shard_with_sidecar("torn-copy", Some(b"before"));
    let root = crate::node::segments_root(&index_path);
    std::fs::create_dir_all(&root).unwrap();
    let live = SegmentCatalog::manifest_path(&root);
    std::fs::write(&live, b"the compacted manifest").unwrap();
    std::fs::write(manifest_backup_path(&root), b"{ torn").unwrap();
    super::super::recovery::write_marker(&index_path, &marker(true)).unwrap();
    let message = recover_interrupted(&index_path).unwrap_err();
    assert!(
        message.contains("does not parse") && message.contains("resolve by hand"),
        "{message}"
    );
    assert_eq!(std::fs::read(&live).unwrap(), b"the compacted manifest");
    assert_eq!(sidecar(&index_path).unwrap(), b"before");
    assert!(marker_path(&index_path).is_file());
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

/// A `segments/` entry whose type cannot be read stops the rollback with
/// its name, and stays on disk; one whose type reads is removed.
#[test]
fn an_unreadable_segment_entry_stops_the_rollback_by_name() {
    let index_path = shard_with_sidecar("entry-type", None);
    let root = crate::node::segments_root(&index_path);
    let staged = root.join("segments").join("seg-staged");
    std::fs::create_dir_all(&staged).unwrap();

    FAIL_ENTRY_TYPE.with(|fail| fail.set(true));
    let refusal =
        std::panic::catch_unwind(|| remove_unpublished_segments(&root, None)).unwrap_err();
    let message = refusal.downcast_ref::<String>().unwrap();
    assert!(
        message.contains("read the type of") && message.contains("seg-staged"),
        "{message}"
    );
    assert!(staged.is_dir(), "an entry it cannot read stays on disk");

    remove_unpublished_segments(&root, None);
    assert!(!staged.exists(), "an unpublished segment it can read goes");
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

/// Copies left without a marker: the manifest copy, and the live-docs copy
/// beside the sidecar holding `b"flushed"`.
fn shard_with_leftover_copies(label: &str) -> (PathBuf, [PathBuf; 2]) {
    let index = shard_with_sidecar(label, Some(b"flushed"));
    let root = crate::node::segments_root(&index);
    std::fs::create_dir_all(&root).unwrap();
    let copy = manifest_backup_path(&root);
    std::fs::write(&copy, b"saved manifest").unwrap();
    keep_live_docs(&index).unwrap();
    (index.clone(), [copy, live_docs_backup_path(&index)])
}

fn assert_copies_kept([copy, sidecar_copy]: &[PathBuf; 2]) {
    assert_eq!(std::fs::read(copy).unwrap(), b"saved manifest");
    assert_eq!(std::fs::read(sidecar_copy).unwrap(), b"flushed");
}

#[test]
fn absent_marker_cleanup_syncs_its_parent_before_removing_either_copy() {
    use crate::compaction::recovery::{CommitFault, FAIL_COMMIT};
    let (index, copies) = shard_with_leftover_copies("absent-sync");
    FAIL_COMMIT.with(|fault| fault.set(Some(CommitFault::SyncIo)));
    let refusal = retirable_copies(&index).unwrap_err();
    assert!(refusal.contains("before retiring copies"), "{refusal}");
    assert_copies_kept(&copies);
    std::fs::remove_dir_all(index.parent().unwrap()).unwrap();
}

/// A copy whose presence cannot be checked refuses the retire by name, and
/// the copy checked before it stays; once both check, both go.
#[test]
fn a_copy_it_cannot_check_refuses_the_retire_and_removes_neither() {
    let (index, copies) = shard_with_leftover_copies("unchecked-copy");
    let root = crate::node::segments_root(&index);
    let aside = root.with_extension("aside");
    std::fs::rename(&root, &aside).unwrap();
    std::fs::write(&root, b"not a catalog").unwrap();
    let refusal = retirable_copies(&index).unwrap_err();
    let named = format!("check for {}", copies[0].display());
    assert!(refusal.contains(&named), "{refusal}");
    std::fs::remove_file(&root).unwrap();
    std::fs::rename(&aside, &root).unwrap();
    assert_copies_kept(&copies);

    retire_copies(&retirable_copies(&index).unwrap());
    assert!(copies.iter().all(|copy| !copy.exists()));
    std::fs::remove_dir_all(index.parent().unwrap()).unwrap();
}

/// Copies beside a marker are its rollback's to settle: the retire refuses,
/// naming the marker, and removes neither.
#[test]
fn a_marker_on_disk_refuses_the_retire() {
    let (index, copies) = shard_with_leftover_copies("retire-beside-marker");
    super::super::recovery::write_marker(&index, &marker(true)).unwrap();
    let refusal = retirable_copies(&index).unwrap_err();
    assert!(
        refusal.contains(&marker_path(&index).display().to_string()),
        "{refusal}"
    );
    assert_copies_kept(&copies);
    std::fs::remove_dir_all(index.parent().unwrap()).unwrap();
}

/// An unresolved settlement refuses the rollback and the retire alike, and
/// neither removes a copy.
#[test]
fn an_unresolved_settlement_refuses_the_rollback_and_the_retire() {
    let (index, copies) = shard_with_leftover_copies("unsettled");
    std::fs::write(super::super::settlement::settlement_path(&index), b"{}").unwrap();
    let retire = retirable_copies(&index).map(|copies| retire_copies(&copies));
    for refused in [recover_interrupted(&index), retire] {
        let refusal = refused.unwrap_err();
        assert!(refusal.contains("is unresolved"), "{refusal}");
    }
    assert_copies_kept(&copies);
    std::fs::remove_dir_all(index.parent().unwrap()).unwrap();
}

/// How the live manifest under a marker cannot be read.
#[derive(Clone, Copy, Debug)]
enum LiveManifest {
    /// The catalog root is a file.
    RootIsAFile,
    /// The catalog root links to a directory that is not there.
    RootLinkedToMissingDirectory,
    /// `segments.json` is there and does not parse, over a manifest copy
    /// that does.
    Torn,
}

/// Put the catalog root and its live manifest in the state `how` names;
/// returns the manifest's bytes when there is one.
fn unreadable_live_manifest(root: &Path, how: LiveManifest) -> Option<Vec<u8>> {
    match how {
        LiveManifest::RootIsAFile => std::fs::write(root, b"not a catalog").unwrap(),
        LiveManifest::RootLinkedToMissingDirectory => {
            std::os::unix::fs::symlink(root.with_extension("missing"), root).unwrap()
        }
        LiveManifest::Torn => {
            std::fs::create_dir_all(root).unwrap();
            let copy = SegmentSetManifest::default();
            crate::segments::write_manifest_file(&manifest_backup_path(root), &copy).unwrap();
            std::fs::write(SegmentCatalog::manifest_path(root), b"{ torn").unwrap();
            return Some(b"{ torn".to_vec());
        }
    }
    None
}

/// A live manifest the open could not read refuses the rollback before its
/// first step, naming the marker and the manifest, whether or not the
/// cutover kept a copy.
#[test]
fn a_live_manifest_it_cannot_read_refuses_the_rollback_before_its_first_step() {
    use LiveManifest::*;
    for manifest_kept in [false, true] {
        for how in [RootIsAFile, RootLinkedToMissingDirectory, Torn] {
            let index_path = shard_with_sidecar("unreadable-live", Some(b"before"));
            let root = crate::node::segments_root(&index_path);
            let live = unreadable_live_manifest(&root, how);
            let interrupted = CommitMarker {
                manifest_kept,
                ..marker(true)
            };
            super::super::recovery::write_marker(&index_path, &interrupted).unwrap();
            let refusal = recover_interrupted(&index_path).unwrap_err();
            let marker = marker_path(&index_path).display().to_string();
            assert!(
                refusal.contains(&marker) && refusal.contains(&root.display().to_string()),
                "{how:?}, manifest_kept {manifest_kept}: {refusal}"
            );
            assert!(marker_path(&index_path).is_file());
            assert_eq!(sidecar(&index_path).unwrap(), b"before");
            let kind = std::fs::symlink_metadata(&root).unwrap().file_type();
            assert_eq!(kind.is_file(), matches!(how, RootIsAFile));
            assert_eq!(
                std::fs::read(SegmentCatalog::manifest_path(&root)).ok(),
                live
            );
            if matches!(how, Torn) {
                assert!(manifest_backup_path(&root).is_file());
            }
            std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
        }
    }
}

/// A link to itself where a cutover leaves a file or a directory: every
/// read through it fails, and not with "not found".
fn loop_at(path: &Path) {
    let _ = std::fs::remove_file(path);
    std::os::unix::fs::symlink(path, path).unwrap();
}

fn stops(step: impl FnOnce() + std::panic::UnwindSafe) -> String {
    let stopped = std::panic::catch_unwind(step).expect_err("the rollback stops");
    stopped.downcast_ref::<String>().unwrap().clone()
}

#[cfg(unix)]
#[test]
fn a_kept_sidecar_that_cannot_be_read_stops_the_rollback() {
    let index_path = shard_with_sidecar("kept-loop", Some(b"after"));
    let kept = live_docs_backup_path(&index_path);
    loop_at(&kept);
    let message = stops(|| restore_live_docs(&index_path, &marker(true)));
    assert!(message.contains(&kept.display().to_string()), "{message}");
    assert_eq!(sidecar(&index_path).as_deref(), Some(&b"after"[..]));
    assert!(std::fs::symlink_metadata(&kept).is_ok(), "the copy stays");
}

#[cfg(unix)]
#[test]
fn a_new_sidecar_that_cannot_be_read_stops_the_rollback() {
    let index_path = shard_with_sidecar("new-loop", None);
    let live = crate::node::live_docs_sidecar_path(&index_path);
    loop_at(&live);
    let message = stops(|| restore_live_docs(&index_path, &marker(false)));
    assert!(message.contains(&live.display().to_string()), "{message}");
    assert!(
        std::fs::symlink_metadata(&live).is_ok(),
        "nothing is removed"
    );
}

#[cfg(unix)]
#[test]
fn a_rewritten_generation_that_cannot_be_read_stops_the_rollback() {
    let index_path = shard_with_sidecar("gen-loop", None);
    let wal_dir = wal::wal_dir(&index_path);
    std::fs::create_dir_all(&wal_dir).unwrap();
    let new_gen = wal::gen_dir(&wal_dir, 0);
    loop_at(&new_gen);
    let message = stops(|| remove_rewritten_generation(&index_path, &marker(true)));
    assert!(
        message.contains(&new_gen.display().to_string()),
        "{message}"
    );
    let looped = index_path.with_extension("looped");
    loop_at(&looped);
    let message = stops(|| sync_dir(&looped));
    assert!(message.contains(&looped.display().to_string()), "{message}");
}

#[cfg(unix)]
#[test]
fn a_directory_reached_through_a_link_is_synced_and_a_dangling_link_stops() {
    let index_path = shard_with_sidecar("linked-dir", None);
    let target = index_path.with_extension("other-disk");
    std::fs::create_dir_all(&target).unwrap();
    let linked = index_path.with_extension("linked");
    std::os::unix::fs::symlink(&target, &linked).unwrap();
    sync_dir(&linked);
    std::fs::remove_dir(&target).unwrap();
    let message = stops(|| sync_dir(&linked));
    assert!(message.contains("link to a missing target"), "{message}");
}
