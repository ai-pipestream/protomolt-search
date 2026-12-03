//! A commit marker that stays on disk with no cutover pending refuses the
//! next from-segments run before it writes anything.

use super::walless_fixture::{compact_by_num, served_texts, walless_fixture};
use super::*;

/// The marker, the manifest copy its rollback restores, and the live
/// manifest, as bytes.
fn recovery_files(index_path: &Path) -> Vec<Vec<u8>> {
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

fn segment_dirs(index_path: &Path) -> Vec<String> {
    let dir = crate::node::segments_root(index_path).join("segments");
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// Cut over, then leave the marker on disk with no commit pending, as a
/// closing flush whose marker removal fails leaves it: the commit takes
/// the pending cutover before it removes the marker. The next flush then
/// succeeds.
async fn cut_over_and_strand_the_marker(index_path: &Path, node: &NodeServiceImpl) {
    // Only a flush writes the live-docs sidecar, so a directory in its
    // place fails the closing flush and nothing before it.
    let sidecar = crate::node::live_docs_sidecar_path(index_path);
    let obstruction = sidecar.clone();
    segment_staging_hook::install_at(
        segment_staging_hook::Point::CutoverSeal,
        index_path.to_path_buf(),
        move |_| {
            std::fs::remove_file(&obstruction).map_err(|e| e.to_string())?;
            std::fs::create_dir(&obstruction).map_err(|e| e.to_string())
        },
    );
    let status = compact_by_num(node).await.unwrap_err();
    assert!(
        status.message().contains("pending its closing flush"),
        "{status}"
    );
    std::fs::remove_dir(&sidecar).unwrap();
    let pending = crate::node::write_shard(&node.state)
        .pending_compaction
        .take();
    assert!(pending.is_some(), "the cutover reached serving state");
    drop(pending);
    node.flush_index().unwrap();
    assert!(marker_path(index_path).is_file());
    // The closing flush that failed left the work directory; an operator
    // removes it as its refusal says.
    std::fs::remove_dir_all(default_work_dir(index_path)).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_marker_with_no_pending_cutover_refuses_a_walless_run() {
    let (index_path, node) = walless_fixture("stale-marker", 120);
    cut_over_and_strand_the_marker(&index_path, &node).await;
    let files = recovery_files(&index_path);
    let segments = segment_dirs(&index_path);

    for dry_run in [false, true] {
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
        let marker = marker_path(&index_path).display().to_string();
        assert!(status.message().contains(&marker), "{status}");
    }
    assert_eq!(recovery_files(&index_path), files);
    assert_eq!(segment_dirs(&index_path), segments);
    assert!(!default_work_dir(&index_path).exists());
    assert_eq!(served_texts(&node).len(), 120);

    // The marker's rollback at the next open still finds the manifest
    // copy it was written with, so the shard opens on every row, and the
    // same request then runs.
    let config = node.config.clone();
    drop(node);
    let node = NodeServiceImpl::open(config, None).unwrap();
    assert!(!marker_path(&index_path).exists());
    assert_eq!(served_texts(&node).len(), 120);
    let response = compact_by_num(&node).await.unwrap();
    assert_eq!((response.rows_before, response.rows_after), (120, 120));
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}
