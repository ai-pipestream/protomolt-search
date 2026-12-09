//! Compaction settlement with simulated namespace errors on a private fixture.

use super::*;

/// A later successful syscall cannot prove what the failed operation persisted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ambiguous_commit_refuses_flush_and_export_and_keeps_rollback_inputs() {
    for fault in [
        CommitFault::SyncIo,
        CommitFault::UnlinkIo,
        CommitFault::UnlinkLandedIo,
    ] {
        let (path, node) = walless_fixture("ambiguous-flush", 120);
        let before = published_segments(&path);
        compact_failing_the_commit(&node, fault).await;
        assert_eq!(marker_path(&path).exists(), fault == CommitFault::UnlinkIo);
        node.flush_index()
            .expect_err("a clean retry cannot settle a storage error");
        let export = path.parent().unwrap().join("export");
        std::fs::create_dir(&export).unwrap();
        let refusal = node
            .export_snapshot_blocking(&export)
            .expect_err("uncertain snapshot");
        assert!(
            refusal.message().contains("settlement is uncertain"),
            "{refusal}"
        );
        assert_eq!(std::fs::read_dir(export).unwrap().count(), 0);
        assert_rollback_inputs_kept(&path, &before);
        refused_while_pending(&node).await;
        drop(node);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ambiguous_commit_refuses_reopen_in_either_namespace_state() {
    for fault in [
        CommitFault::UnlinkIo,
        CommitFault::UnlinkLandedIo,
        CommitFault::SyncIo,
    ] {
        let (path, node) = walless_fixture("ambiguous-open", 120);
        let before = published_segments(&path);
        compact_failing_the_commit(&node, fault).await;
        let visible = published_segments(&path);
        let config = node.config.clone();
        drop(node);
        if fault == CommitFault::SyncIo {
            // Model a clean subsequent barrier followed by recovery of the pre-unlink namespace.
            let marker = marker_path(&path);
            crate::postings::fsync_parent(&marker).unwrap();
            std::fs::copy(
                crate::compaction::settlement::settlement_path(&path),
                marker,
            )
            .unwrap();
        }
        let error = NodeServiceImpl::open(config, None)
            .err()
            .expect("restart must refuse");
        assert!(error.contains("settlement"), "{error}");
        assert_eq!(published_segments(&path), visible);
        assert_eq!(
            marker_path(&path).exists(),
            fault != CommitFault::UnlinkLandedIo
        );
        assert_rollback_inputs_kept(&path, &before);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }
}

/// An interrupted syscall can run again. A failure to retire an old copy
/// after the decision leaves the acknowledged generation usable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_settlement_and_failed_retirement_preserve_the_committed_rows() {
    let (path, node) = walless_fixture("settlement-retirement", 120);
    let texts = sorted_texts(&node);
    compact_failing_the_commit(&node, CommitFault::Removal).await;
    let copy = manifest_backup_path(&crate::node::segments_root(&path));
    std::fs::remove_file(&copy).unwrap();
    std::fs::create_dir(&copy).unwrap();
    FAIL_COMMIT.with(|fail| fail.set(Some(CommitFault::InterruptedUnlink)));
    node.flush_index().unwrap();
    assert_eq!(FAIL_COMMIT.with(std::cell::Cell::take), None);
    assert!(
        copy.is_dir(),
        "the retirement failed after a durable decision"
    );
    let config = node.config.clone();
    drop(node);
    let node = NodeServiceImpl::open(config, None).unwrap();
    assert_eq!(sorted_texts(&node), texts);
    node.flush_index().unwrap();
    drop(node);
    std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
}

/// An open that cannot sync the marker's directory before it retires the
/// copies a finished cutover left refuses and keeps both; the next open
/// retires them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_that_cannot_retire_leftover_copies_refuses_and_keeps_them() {
    let (path, node) = walless_fixture("retire-refused", 16);
    let config = node.config.clone();
    drop(node);
    let copies = [
        manifest_backup_path(&crate::node::segments_root(&path)),
        live_docs_backup_path(&path),
    ];
    for copy in &copies {
        std::fs::write(copy, b"left behind").unwrap();
    }
    FAIL_COMMIT.with(|fail| fail.set(Some(CommitFault::SyncIo)));
    let refusal = NodeServiceImpl::open(config.clone(), None)
        .err()
        .expect("the open refuses");
    assert_eq!(FAIL_COMMIT.with(std::cell::Cell::take), None);
    assert!(refusal.contains("before retiring copies"), "{refusal}");
    assert!(copies.iter().all(|copy| copy.is_file()));
    drop(NodeServiceImpl::open(config, None).unwrap());
    assert!(copies.iter().all(|copy| !copy.exists()));
    std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
}

/// An open refused at its last check before it serves, the live-docs
/// sidecar describing more rows than the shard holds, keeps the copies a
/// finished cutover left; the open that succeeds retires them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_refused_at_its_last_check_keeps_leftover_copies() {
    let (larger, node) = walless_fixture("retire-last-larger", 24);
    drop(node);
    let (path, node) = walless_fixture("retire-last", 16);
    let config = node.config.clone();
    drop(node);
    let copies = [
        manifest_backup_path(&crate::node::segments_root(&path)),
        live_docs_backup_path(&path),
    ];
    for copy in &copies {
        std::fs::write(copy, b"left behind").unwrap();
    }
    let sidecar = crate::node::live_docs_sidecar_path(&path);
    let own = std::fs::read(&sidecar).unwrap();
    std::fs::copy(crate::node::live_docs_sidecar_path(&larger), &sidecar).unwrap();
    let refusal = NodeServiceImpl::open(config.clone(), None)
        .err()
        .expect("the open refuses");
    assert!(refusal.contains("live-doc overlay describes"), "{refusal}");
    assert!(copies.iter().all(|copy| copy.is_file()));
    std::fs::write(&sidecar, own).unwrap();
    drop(NodeServiceImpl::open(config, None).unwrap());
    assert!(copies.iter().all(|copy| !copy.exists()));
    for shard in [&larger, &path] {
        std::fs::remove_dir_all(shard.parent().unwrap()).unwrap();
    }
}
