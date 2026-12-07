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
    let refusal = std::panic::catch_unwind(|| recover_interrupted(&index_path)).unwrap_err();
    let message = refusal.downcast_ref::<String>().unwrap();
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
    let refusal = std::panic::catch_unwind(|| recover_interrupted(&index_path)).unwrap_err();
    let message = refusal.downcast_ref::<String>().unwrap();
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

#[test]
fn absent_marker_cleanup_syncs_its_parent_before_removing_either_copy() {
    use crate::compaction::recovery::{CommitFault, FAIL_COMMIT};
    let index = shard_with_sidecar("absent-sync", Some(b"flushed"));
    let root = crate::node::segments_root(&index);
    std::fs::create_dir_all(&root).unwrap();
    let copy = manifest_backup_path(&root);
    std::fs::write(&copy, b"saved manifest").unwrap();
    keep_live_docs(&index).unwrap();
    FAIL_COMMIT.with(|fault| fault.set(Some(CommitFault::SyncIo)));
    let refusal = std::panic::catch_unwind(|| recover_interrupted(&index)).unwrap_err();
    assert!(refusal
        .downcast_ref::<String>()
        .unwrap()
        .contains("before retiring copies"));
    assert_eq!(std::fs::read(&copy).unwrap(), b"saved manifest");
    assert_eq!(
        std::fs::read(live_docs_backup_path(&index)).unwrap(),
        b"flushed"
    );
    std::fs::remove_dir_all(index.parent().unwrap()).unwrap();
}
