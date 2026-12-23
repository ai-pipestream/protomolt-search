//! A closing flush that fails before or during its commit keeps the cutover
//! pending until a later Flush commits it, and what would build on the new
//! generation refuses meanwhile.

use std::collections::BTreeSet;

use super::walless_fixture::{compact_by_num, served_texts, unpublished_outputs, walless_fixture};
use super::*;
use crate::compaction::recovery::{CommitFault, FAIL_COMMIT};
use crate::stats_identity::StatsClaim;

/// Run the partitioned compaction with its closing flush's commit failing
/// at `fault`. Only the closing flush commits on the run's thread.
pub(in crate::compaction) async fn compact_failing_the_commit(
    node: &NodeServiceImpl,
    fault: CommitFault,
) {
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

/// Run the partitioned compaction with its closing flush failing at the
/// sidecar write, before its commit: a directory takes the sidecar's path
/// once the cutover has kept the sidecar.
pub(in crate::compaction) async fn compact_failing_the_sidecar_write(
    node: &NodeServiceImpl,
    index_path: &Path,
) {
    let live = crate::node::live_docs_sidecar_path(index_path);
    let obstructed = live.clone();
    segment_staging_hook::install_at(
        segment_staging_hook::Point::ClosingFlush,
        index_path.to_path_buf(),
        move |_| {
            std::fs::remove_file(&obstructed).map_err(|e| e.to_string())?;
            std::fs::create_dir(&obstructed).map_err(|e| e.to_string())
        },
    );
    let status = compact_by_num(node)
        .await
        .expect_err("the closing flush fails at the sidecar");
    assert_eq!(status.code(), tonic::Code::Internal, "{status}");
    assert!(
        status.message().contains("pending its closing flush")
            && status.message().contains(&live.display().to_string()),
        "{status}"
    );
}

/// What would build on the new generation refuses while the commit is
/// pending: a compaction (a dry run here) and a segment publication.
pub(in crate::compaction) async fn refused_while_pending(node: &NodeServiceImpl) {
    let worker = node.clone();
    let (dry_run, publication) = tokio::task::spawn_blocking(move || {
        let dry_run = worker.compact_shard(&CompactShardRequest {
            partition_column: "num".into(),
            dry_run: true,
            ..Default::default()
        });
        let (claim, epoch) = publication_claim(&worker);
        let publication = worker.publish_segment_rows_blocking(claim, epoch, &[], Vec::new());
        (dry_run, publication)
    })
    .await
    .unwrap();
    let status = dry_run.expect_err("a pending cutover refuses the next run");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
    assert!(
        status.message().contains("pending its closing flush"),
        "{status}"
    );
    let status = publication.expect_err("a pending cutover refuses segment publication");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
    assert!(status.message().contains("active compaction"), "{status}");
}

/// A claim a segment publication would hold, and the catalog epoch it
/// publishes on.
pub(super) fn publication_claim(node: &NodeServiceImpl) -> (StatsClaim, u64) {
    let guard = crate::node::read_shard(&node.state);
    let Some(Bm25Shard::Segmented(shard)) = guard.bm25.as_ref() else {
        panic!("a segmented shard")
    };
    let incarnation = guard.stats_incarnation.bytes().unwrap();
    let claim = StatsClaim::required(guard.stats_epoch, &incarnation).unwrap();
    (claim, shard.snapshot().epoch())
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

/// Where a commit or a rollback ends: no marker or copies, and on disk
/// only the segments the live manifest publishes.
pub(in crate::compaction) fn assert_settled(index_path: &Path) {
    assert!(!marker_path(index_path).exists());
    assert!(!crate::compaction::settlement::settlement_path(index_path).exists());
    assert!(!manifest_backup_path(&crate::node::segments_root(index_path)).exists());
    assert!(!live_docs_backup_path(index_path).exists());
    assert_eq!(
        segments_on_disk(index_path),
        published_segments(index_path),
        "nothing on disk outside the live manifest"
    );
}

/// Every served text, sorted: a compaction relabels rows.
pub(in crate::compaction) fn sorted_texts(node: &NodeServiceImpl) -> Vec<String> {
    let mut texts = served_texts(node);
    texts.sort();
    texts
}

/// Append rows `range` with their vectors; they stay in the tail.
pub(in crate::compaction) fn append_rows(node: &NodeServiceImpl, range: std::ops::Range<usize>) {
    let spec = body_spec();
    let dim = super::walless_fixture::BINDING_DIM;
    let vectors = crate::harness::unit_vectors(range.end, dim, 31);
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
                vector: Some(vectors[i * dim..(i + 1) * dim].to_vec()),
                stable_routing_key: None,
            },
            &mut 0,
            &mut 0,
        )
        .unwrap();
    }
}

/// Append a row and Flush, three times over: each seal takes an id that no
/// directory on disk holds, and nothing is left outside the manifest.
pub(in crate::compaction) fn flush_three_more_rows(node: &NodeServiceImpl, index_path: &Path) {
    for row in 10..13 {
        append_rows(node, row..row + 1);
        node.flush_index().unwrap();
    }
    assert_settled(index_path);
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
    flush_three_more_rows(&node, &index_path);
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
    assert_settled(&index_path);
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
async fn a_closing_flush_failing_before_its_commit_stays_pending_until_a_flush_commits() {
    let (index_path, node) = walless_fixture("pending-sidecar", 120);
    let before = published_segments(&index_path);
    compact_failing_the_sidecar_write(&node, &index_path).await;
    assert!(marker_path(&index_path).is_file());
    assert_rollback_inputs_kept(&index_path, &before);
    refused_while_pending(&node).await;

    let texts = sorted_texts(&node);
    std::fs::remove_dir(crate::node::live_docs_sidecar_path(&index_path)).unwrap();
    node.flush_index().unwrap();
    assert_settled(&index_path);
    assert_eq!(sorted_texts(&node), texts);
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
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
    assert!(
        status.message().contains(&marker)
            && status.message().contains("offline for storage recovery"),
        "{status}"
    );
    assert_rollback_inputs_kept(&index_path, &before);
    refused_while_pending(&node).await;
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

#[path = "settlement_tests.rs"]
mod settlement;

/// A sidecar the cutover cannot keep refuses the install before its
/// marker: nothing is published, staged or copied, and the same request
/// runs once the cause is cleared.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sidecar_the_cutover_cannot_keep_refuses_it_before_the_marker() {
    let (index_path, node) = walless_fixture("keep-refused", 120);
    let live = crate::node::live_docs_sidecar_path(&index_path);
    std::fs::remove_file(&live).unwrap();
    std::fs::create_dir(&live).unwrap();
    let status = compact_by_num(&node).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Internal, "{status}");
    assert!(
        status.message().contains("keep the live-docs sidecar")
            && status.message().contains(&live.display().to_string()),
        "{status}"
    );
    assert!(!marker_path(&index_path).exists());
    assert!(!manifest_backup_path(&crate::node::segments_root(&index_path)).exists());
    assert!(!live_docs_backup_path(&index_path).exists());
    assert_eq!(unpublished_outputs(&index_path), Vec::<String>::new());
    assert!(!default_work_dir(&index_path).exists());
    assert!(crate::node::read_shard(&node.state)
        .pending_compaction
        .is_none());
    assert_eq!(served_texts(&node).len(), 120);

    std::fs::remove_dir(&live).unwrap();
    node.flush_index().unwrap();
    let response = compact_by_num(&node).await.unwrap();
    assert_eq!((response.rows_before, response.rows_after), (120, 120));
    assert_settled(&index_path);
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

/// A filesystem that refuses hard links refuses the run before it builds
/// anything. A dry run writes nothing, so it does not probe.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_filesystem_refusing_hard_links_refuses_the_run_before_the_build() {
    let (index_path, node) = walless_fixture("link-probe", 120);
    let mut probe = index_path.as_os_str().to_owned();
    probe.push(format!(".link-probe-{}", std::process::id()));
    let probe = PathBuf::from(probe);
    let mut link = probe.clone().into_os_string();
    link.push(".link");
    let link = PathBuf::from(link);
    // A directory where the probe links makes the link fail.
    std::fs::create_dir(&link).unwrap();
    let status = compact_by_num(&node).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
    assert!(status.message().contains("as a hard link"), "{status}");
    assert!(!probe.exists() && !default_work_dir(&index_path).exists());
    assert_eq!(unpublished_outputs(&index_path), Vec::<String>::new());
    let worker = node.clone();
    tokio::task::spawn_blocking(move || {
        worker.compact_shard(&CompactShardRequest {
            partition_column: "num".into(),
            dry_run: true,
            ..Default::default()
        })
    })
    .await
    .unwrap()
    .expect("a dry run does not probe");

    std::fs::remove_dir(&link).unwrap();
    compact_by_num(&node).await.unwrap();
    assert_settled(&index_path);
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}
