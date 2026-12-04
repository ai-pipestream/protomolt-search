//! A commit marker left on disk with no cutover pending refuses the next run
//! before it writes anything, and removing it by hand keeps every row.

use super::walless_fixture::{compact_by_num, served_texts, walless_fixture};
use super::*;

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

fn sorted_texts(node: &NodeServiceImpl) -> Vec<String> {
    let mut texts = served_texts(node);
    texts.sort();
    texts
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
    // The shard keeps taking writes and flushes. One more row stays in the
    // tail, which a run's cutoff seal would seal into a new segment.
    append_rows(&node, 0..3);
    node.flush_index().unwrap();
    append_rows(&node, 3..4);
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

    // The resolution the refusal names keeps every row, the rows flushed
    // after the marker was left included: once the tail is flushed too, the
    // shard opens on all of them and the same request then runs.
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
