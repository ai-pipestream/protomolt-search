//! The live-docs sidecar a cutover keeps comes back on a rollback, however
//! far the new generation got.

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
