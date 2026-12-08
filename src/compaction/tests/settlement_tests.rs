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
