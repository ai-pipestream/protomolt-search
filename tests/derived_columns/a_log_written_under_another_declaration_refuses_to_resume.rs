//! Moved from `derived_columns.rs` unchanged, to keep that file under its line
//! ceiling.

use super::*;

#[test]
fn a_log_written_under_another_declaration_refuses_to_resume() {
    let dir = tempdir("wal-declaration");
    let index_path = dir.join("shard.tv");
    let node = NodeServiceImpl::open(config(Some(index_path.clone()), Some(declaration())), None)
        .expect("the first open creates the log");
    drop(node);
    let other = changed_declaration();
    let err = NodeServiceImpl::open(config(Some(index_path.clone()), Some(other.clone())), None)
        .err()
        .unwrap();
    assert!(
        err.contains("the log was written under derived-column declaration")
            && err.contains(declaration().fingerprint())
            && err.contains(other.fingerprint()),
        "{err}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
