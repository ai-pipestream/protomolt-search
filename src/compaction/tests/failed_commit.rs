//! A closing flush whose commit fails keeps the cutover pending until a
//! later Flush completes it, so a reopen serves every row a Flush acked:
//! the new generation's once a Flush commits, the replaced one's after a
//! restart while the commit is pending.

use std::collections::BTreeSet;

use super::walless_fixture::{served_texts, walless_fixture};
use super::*;
use crate::compaction::recovery::{CommitFault, FAIL_COMMIT};

/// Run the partitioned compaction with its closing flush's commit failing
/// at `fault`. Only the closing flush commits on the run's thread.
async fn compact_failing_the_commit(node: &NodeServiceImpl, fault: CommitFault) {
    let worker = node.clone();
    let (status, fault_left) = tokio::task::spawn_blocking(move || {
        FAIL_COMMIT.with(|fail| fail.set(Some(fault)));
        let outcome = worker.compact_shard(&CompactShardRequest {
            partition_column: "num".into(),
            tail_bound: 16,
            ..Default::default()
        });
        (outcome, FAIL_COMMIT.with(std::cell::Cell::take))
    })
    .await
    .unwrap();
    assert_eq!(
        fault_left, None,
        "the closing flush took the injected fault"
    );
    let status = status.expect_err("the closing flush fails its commit");
    assert_eq!(status.code(), tonic::Code::Internal, "{status}");
    assert!(
        status.message().contains("complete compaction cutover"),
        "{status}"
    );
}

/// A dry run is refused because the cutover is still pending.
async fn refused_while_pending(node: &NodeServiceImpl) {
    let worker = node.clone();
    let status = tokio::task::spawn_blocking(move || {
        worker.compact_shard(&CompactShardRequest {
            partition_column: "num".into(),
            dry_run: true,
            ..Default::default()
        })
    })
    .await
    .unwrap()
    .expect_err("a pending cutover refuses the next run");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
    assert!(
        status.message().contains("pending its closing flush"),
        "{status}"
    );
}

fn published_segments(index_path: &Path) -> BTreeSet<String> {
    SegmentCatalog::read_manifest(&crate::node::segments_root(index_path))
        .unwrap()
        .unwrap()
        .segments
        .into_iter()
        .map(|segment| segment.segment_id)
        .collect()
}

fn segments_on_disk(index_path: &Path) -> BTreeSet<String> {
    std::fs::read_dir(crate::node::segments_root(index_path).join("segments"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

/// What a rollback restores is still on disk: the manifest copy, the
/// live-docs copy, and every segment published before the run.
fn assert_rollback_inputs_kept(index_path: &Path, before: &BTreeSet<String>) {
    let root = crate::node::segments_root(index_path);
    assert!(manifest_backup_path(&root).is_file());
    assert!(live_docs_backup_path(index_path).is_file());
    assert!(segments_on_disk(index_path).is_superset(before));
}

/// The committed end state: no marker or copies, and on disk only the
/// segments the live manifest publishes.
pub(in crate::compaction) fn assert_committed(index_path: &Path) {
    assert!(!marker_path(index_path).exists());
    assert!(!manifest_backup_path(&crate::node::segments_root(index_path)).exists());
    assert!(!live_docs_backup_path(index_path).exists());
    assert_eq!(
        segments_on_disk(index_path),
        published_segments(index_path),
        "the commit retires every replaced segment"
    );
}

/// Every served text, sorted: a compaction relabels rows.
pub(in crate::compaction) fn sorted_texts(node: &NodeServiceImpl) -> Vec<String> {
    let mut texts = served_texts(node);
    texts.sort();
    texts
}

/// Append rows `range` with their vectors; they stay in the tail.
fn append_rows(node: &NodeServiceImpl, range: std::ops::Range<usize>) {
    let spec = body_spec();
    let vectors = crate::harness::unit_vectors(range.end, 64, 31);
    for i in range {
        let text = format!("later row{i} common");
        let analyzed = crate::analyzer::analyze_document_native(&text, Some(&spec)).unwrap();
        let mut guard = crate::node::write_shard(&node.state);
        node.apply_document_locked(
            &mut guard,
            crate::node::MaterializedDocument {
                doc: AddDocumentsRequest {
                    text,
                    analysis: Some(spec.clone()),
                    integers: vec![crate::pb::IntegerValue {
                        field: "num".into(),
                        value: 1_000 + i as i64,
                    }],
                    ..Default::default()
                },
                analyzed,
                vector: Some(vectors[i * 64..(i + 1) * 64].to_vec()),
                stable_routing_key: None,
            },
            &mut 0,
            &mut 0,
        )
        .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_marker_removal_loses_no_row_a_later_flush_acked() {
    let (index_path, node) = walless_fixture("failed-removal", 120);
    compact_failing_the_commit(&node, CommitFault::Removal).await;
    assert!(marker_path(&index_path).is_file());
    node.flush_index().unwrap();
    append_rows(&node, 0..5);
    node.flush_index().unwrap();
    let texts = sorted_texts(&node);
    assert_eq!(texts.len(), 125);

    let config = node.config.clone();
    drop(node);
    let node = NodeServiceImpl::open(config, None).unwrap();
    assert_eq!(sorted_texts(&node), texts);
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

/// The commit failing at `fault` stays pending through a retry that fails
/// too, and the next Flush that commits retires what the cutover replaced.
async fn a_failed_commit_stays_pending(fault: CommitFault, label: &str) {
    let (index_path, node) = walless_fixture(label, 120);
    let before = published_segments(&index_path);
    compact_failing_the_commit(&node, fault).await;
    assert_eq!(
        marker_path(&index_path).is_file(),
        fault == CommitFault::Removal
    );
    assert_rollback_inputs_kept(&index_path, &before);
    refused_while_pending(&node).await;

    FAIL_COMMIT.with(|fail| fail.set(Some(fault)));
    let status = node
        .flush_index()
        .expect_err("a Flush retries the pending commit");
    assert_eq!(FAIL_COMMIT.with(std::cell::Cell::take), None);
    assert!(
        status.message().contains("complete compaction cutover"),
        "{status}"
    );
    refused_while_pending(&node).await;
    assert_rollback_inputs_kept(&index_path, &before);

    let texts = sorted_texts(&node);
    node.flush_index().unwrap();
    assert_committed(&index_path);
    assert_eq!(sorted_texts(&node), texts);
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_marker_removal_stays_pending_until_a_flush_commits() {
    a_failed_commit_stays_pending(CommitFault::Removal, "pending-removal").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_sync_after_the_marker_removal_stays_pending_until_a_flush_commits() {
    a_failed_commit_stays_pending(CommitFault::DirectorySync, "pending-sync").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_marker_gone_before_the_commit_removed_it_refuses_to_retire() {
    let (index_path, node) = walless_fixture("vanished-marker", 120);
    let before = published_segments(&index_path);
    compact_failing_the_commit(&node, CommitFault::Removal).await;
    std::fs::remove_file(marker_path(&index_path)).unwrap();
    let status = node
        .flush_index()
        .expect_err("the commit never removed the marker");
    let marker = marker_path(&index_path).display().to_string();
    assert!(status.message().contains(&marker), "{status}");
    assert_rollback_inputs_kept(&index_path, &before);
    refused_while_pending(&node).await;
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

/// Restart with the commit still failing after `appended` more rows were
/// sealed by a Flush that answered the failure: the open rolls back to
/// the rows flushed before the run, a flushed delete included.
async fn a_restart_while_pending_rolls_back(appended: usize, label: &str) {
    let (index_path, node) = walless_fixture(label, 120);
    {
        let mut guard = crate::node::write_shard(&node.state);
        node.delete_documents_locked(&mut guard, &[3], None)
            .unwrap();
    }
    node.flush_index().unwrap();
    let flushed = sorted_texts(&node);
    assert_eq!(flushed.len(), 119);
    compact_failing_the_commit(&node, CommitFault::Removal).await;
    append_rows(&node, 0..appended);
    FAIL_COMMIT.with(|fail| fail.set(Some(CommitFault::Removal)));
    node.flush_index()
        .expect_err("a Flush retries the pending commit");
    assert_eq!(FAIL_COMMIT.with(std::cell::Cell::take), None);

    let config = node.config.clone();
    drop(node);
    let node = NodeServiceImpl::open(config, None).unwrap();
    assert_eq!(sorted_texts(&node), flushed);
    assert!(!marker_path(&index_path).exists());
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
