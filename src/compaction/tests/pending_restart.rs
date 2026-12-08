//! A restart while a cutover is pending rolls back to the generation it
//! replaced: the open serves the rows flushed before the run, and the
//! shard flushes on from there. A rollback that is itself interrupted runs
//! again at the next open and ends in the same place.

use super::failed_commit::{
    append_rows, assert_settled, compact_failing_the_commit, compact_failing_the_sidecar_write,
    flush_three_more_rows, sorted_texts,
};
use super::walless_fixture::walless_fixture;
use super::*;
use crate::compaction::recovery::{CommitFault, FAIL_COMMIT};
use crate::compaction::rollback::INTERRUPT_ROLLBACK;

/// A walless shard whose row 3 is deleted after its fixture flush sealed
/// it, so only the live-docs sidecar holds the delete; with the texts it
/// serves.
fn fixture_with_a_flushed_delete(label: &str) -> (PathBuf, NodeServiceImpl, Vec<String>) {
    let (index_path, node) = walless_fixture(label, 120);
    {
        let mut guard = crate::node::write_shard(&node.state);
        node.delete_documents_locked(&mut guard, &[3], None)
            .unwrap();
    }
    node.flush_index().unwrap();
    let flushed = sorted_texts(&node);
    assert_eq!(flushed.len(), 119);
    (index_path, node, flushed)
}

/// A cutover left pending after `appended` more rows were sealed by a
/// Flush whose commit failed too.
async fn pending_after_more_seals(node: &NodeServiceImpl, appended: usize) {
    compact_failing_the_commit(node, CommitFault::Removal).await;
    append_rows(node, 0..appended);
    FAIL_COMMIT.with(|fail| fail.set(Some(CommitFault::Removal)));
    node.flush_index()
        .expect_err("a Flush retries the pending commit");
    assert_eq!(FAIL_COMMIT.with(std::cell::Cell::take), None);
    // A staging temporary a crash left, which no manifest publishes.
    let index_path = node.config.index_path.as_ref().unwrap();
    let segments = crate::node::segments_root(index_path).join("segments");
    std::fs::create_dir(segments.join(".tmp-0-0-0")).unwrap();
}

/// The reopened shard serves `flushed`, holds nothing a rollback left, and
/// keeps flushing.
fn assert_rolled_back(node: &NodeServiceImpl, index_path: &Path, flushed: &[String]) {
    assert_eq!(sorted_texts(node), flushed);
    assert_settled(index_path);
    flush_three_more_rows(node, index_path);
    assert_eq!(sorted_texts(node).len(), flushed.len() + 3);
}

fn restart(node: NodeServiceImpl) -> NodeServiceImpl {
    let config = node.config.clone();
    drop(node);
    NodeServiceImpl::open(config, None).unwrap()
}

async fn a_restart_while_pending_rolls_back(appended: usize, label: &str) {
    let (index_path, node, flushed) = fixture_with_a_flushed_delete(label);
    pending_after_more_seals(&node, appended).await;
    let node = restart(node);
    assert_rolled_back(&node, &index_path, &flushed);
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_while_the_commit_is_pending_keeps_a_flushed_delete() {
    a_restart_while_pending_rolls_back(0, "restart-delete").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_while_the_commit_is_pending_drops_only_unacked_rows() {
    a_restart_while_pending_rolls_back(5, "restart-rows").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_after_a_closing_flush_failed_before_its_commit_rolls_back() {
    let (index_path, node, flushed) = fixture_with_a_flushed_delete("restart-sidecar");
    compact_failing_the_sidecar_write(&node, &index_path).await;
    // The sidecar's path is free again, as after a crash in the write.
    std::fs::remove_dir(crate::node::live_docs_sidecar_path(&index_path)).unwrap();
    let node = restart(node);
    assert_rolled_back(&node, &index_path, &flushed);
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rollback_interrupted_after_any_step_runs_again_at_the_next_open() {
    let mut steps = 1;
    loop {
        let label = format!("interrupted-rollback-{steps}");
        let (index_path, node, flushed) = fixture_with_a_flushed_delete(&label);
        pending_after_more_seals(&node, 5).await;
        let config = node.config.clone();
        drop(node);
        INTERRUPT_ROLLBACK.with(|left| left.set(Some(steps)));
        let interrupted = std::panic::catch_unwind(|| {
            crate::compaction::recover_interrupted(&index_path).unwrap();
        })
        .is_err();
        INTERRUPT_ROLLBACK.with(|left| left.set(None));
        // The marker goes in the last step but one; the copy, after it.
        assert_eq!(marker_path(&index_path).is_file(), interrupted && steps < 4);
        let copy = manifest_backup_path(&crate::node::segments_root(&index_path));
        assert_eq!(copy.is_file(), interrupted);

        let node = NodeServiceImpl::open(config, None).unwrap();
        assert_rolled_back(&node, &index_path, &flushed);
        drop(node);
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
        if !interrupted {
            // Restoring the manifest, removing unpublished segments,
            // restoring the sidecar and removing the marker.
            assert_eq!(steps, 5, "a from-segments rollback has four steps");
            break;
        }
        steps += 1;
    }
}
