//! A commit marker left on disk with no cutover pending refuses the next run
//! before it writes anything, as it refuses every Flush meanwhile, and
//! removing it by hand keeps every row.

use super::failed_commit::{append_rows, compact_failing_the_commit, sorted_texts};
use super::walless_fixture::{compact_by_num, walless_fixture};
use super::walless_install::refuses_to_flush_past_the_marker;
use super::*;
use crate::compaction::recovery::CommitFault;

/// The marker, the manifest copy its rollback restores, and the live
/// manifest, as bytes.
pub(in crate::compaction) fn recovery_files(index_path: &Path) -> Vec<Vec<u8>> {
    let root = crate::node::segments_root(index_path);
    [
        marker_path(index_path),
        manifest_backup_path(&root),
        SegmentCatalog::manifest_path(&root),
    ]
    .iter()
    .map(|path| std::fs::read(path).unwrap())
    .collect()
}

pub(in crate::compaction) fn segment_dirs(index_path: &Path) -> Vec<String> {
    let dir = crate::node::segments_root(index_path).join("segments");
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// The resolution the refusal names: remove the marker and the manifest
/// copy, with the node still running, and sync.
pub(in crate::compaction) fn remove_the_stale_marker(index_path: &Path) {
    let marker = marker_path(index_path);
    std::fs::remove_file(&marker).unwrap();
    crate::postings::fsync_parent(&marker).unwrap();
    let copy = manifest_backup_path(&crate::node::segments_root(index_path));
    std::fs::remove_file(&copy).unwrap();
    crate::postings::fsync_parent(&copy).unwrap();
}

/// Leave a real cutover's marker and manifest copy on disk with no commit
/// pending: its closing flush fails to remove the marker, and the test drops
/// the pending cutover, standing in for a marker left by anything else.
/// Every Flush refuses from then on.
async fn cut_over_and_strand_the_marker(index_path: &Path, node: &NodeServiceImpl) {
    compact_failing_the_commit(node, CommitFault::Removal).await;
    let pending = crate::node::write_shard(&node.state)
        .pending_compaction
        .take();
    assert!(pending.is_some(), "the cutover reached serving state");
    drop(pending);
    assert!(marker_path(index_path).is_file());
    refuses_to_flush_past_the_marker(node).await;
    // The closing flush that failed left the work directory; an operator
    // removes it as its refusal says.
    std::fs::remove_dir_all(default_work_dir(index_path)).unwrap();
}

async fn refused_by_name(node: &NodeServiceImpl, index_path: &Path, dry_run: bool) {
    let worker = node.clone();
    let status = tokio::task::spawn_blocking(move || {
        worker.compact_shard(&CompactShardRequest {
            partition_column: "num".into(),
            tail_bound: 16,
            dry_run,
            ..Default::default()
        })
    })
    .await
    .unwrap()
    .expect_err("a marker on disk with no pending cutover refuses the run");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
    let marker = marker_path(index_path).display().to_string();
    assert!(status.message().contains(&marker), "{status}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_marker_with_no_pending_cutover_refuses_a_walless_run() {
    let (index_path, node) = walless_fixture("stale-marker", 120);
    cut_over_and_strand_the_marker(&index_path, &node).await;
    // The shard keeps taking writes, and they stay in the tail: no Flush
    // seals them, and a run's cutoff seal would seal them into a new segment.
    append_rows(&node, 0..4);
    refuses_to_flush_past_the_marker(&node).await;
    let files = recovery_files(&index_path);
    let segments = segment_dirs(&index_path);
    let texts = sorted_texts(&node);
    assert_eq!(texts.len(), 124);

    refused_by_name(&node, &index_path, false).await;
    refused_by_name(&node, &index_path, true).await;
    assert_eq!(recovery_files(&index_path), files);
    assert_eq!(segment_dirs(&index_path), segments);
    assert!(!default_work_dir(&index_path).exists());
    assert_eq!(sorted_texts(&node), texts);

    // The resolution the refusal names keeps every row, the rows written
    // after the marker was left included: the shard flushes them, opens on
    // all of them, and the same request then runs.
    remove_the_stale_marker(&index_path);
    node.flush_index().unwrap();
    let config = node.config.clone();
    drop(node);
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    assert_eq!(sorted_texts(&node), texts);
    let response = compact_by_num(&node).await.unwrap();
    assert_eq!((response.rows_before, response.rows_after), (124, 124));
    assert_eq!(sorted_texts(&node), texts);
    drop(node);
    let node = NodeServiceImpl::open(config, None).unwrap();
    assert_eq!(sorted_texts(&node), texts);
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}
