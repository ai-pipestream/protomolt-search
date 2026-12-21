//! A commit marker left on disk with no cutover pending refuses the next run
//! on the WAL path before it writes anything, as it refuses every Flush
//! meanwhile, and removing it by hand keeps every row.

use super::pending_snapshot::pending_cutover;
use super::*;
use crate::compaction::tests::stale_marker::{
    recovery_files, remove_the_stale_marker, segment_dirs,
};
use crate::compaction::{default_work_dir, marker_path};

/// Every row's text, sorted: a rollback or a compaction relabels rows.
fn sorted_texts(node: &NodeServiceImpl) -> Vec<String> {
    use crate::pb::node_service_server::NodeService;
    let rows = crate::node::physical_rows(&node.state.read().unwrap());
    let mut texts: Vec<String> = tokio::runtime::Handle::current()
        .block_on(
            node.get_documents(tonic::Request::new(crate::pb::GetDocumentsRequest {
                doc_ids: (0..rows).collect(),
                ..Default::default()
            })),
        )
        .unwrap()
        .into_inner()
        .documents
        .into_iter()
        .map(|doc| doc.text)
        .collect();
    texts.sort();
    texts
}

/// Leave a real cutover's marker and manifest copy on disk with no commit
/// pending: its closing flush fails to remove the marker, and the test drops
/// the pending cutover, standing in for a marker left by anything else.
/// Every Flush refuses from then on.
fn strand_the_marker(fixture: &Fixture) {
    pending_cutover(fixture);
    let pending = fixture
        .node
        .state
        .write()
        .unwrap()
        .pending_compaction
        .take();
    assert!(pending.is_some(), "the cutover reached serving state");
    drop(pending);
    let index_path = fixture.config.index_path.as_ref().unwrap();
    assert!(marker_path(index_path).is_file());
    refuses_to_flush(fixture);
    // A run with a WAL leaves its work directory after any failure past
    // the preflight; an operator removes it as its refusal says.
    std::fs::remove_dir_all(default_work_dir(index_path)).unwrap();
}

/// The next open rolls back to the manifest the marker names, so no Flush
/// acks a row while it is on disk.
fn refuses_to_flush(fixture: &Fixture) {
    let status = fixture
        .node
        .flush_index()
        .expect_err("a stranded marker refuses every Flush");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
    assert!(status.message().contains("no cutover pending"), "{status}");
}

fn refused_by_name(fixture: &Fixture, dry_run: bool) {
    let status = fixture
        .node
        .compact_shard(&CompactShardRequest {
            dry_run,
            ..Default::default()
        })
        .expect_err("a marker on disk with no pending cutover refuses the run");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
    let marker = marker_path(fixture.config.index_path.as_ref().unwrap());
    let marker = marker.display().to_string();
    assert!(status.message().contains(&marker), "{status}");
}

fn run_stale_marker() {
    let mut fixture = Fixture::new();
    strand_the_marker(&fixture);
    // The shard keeps taking writes, and they stay in the tail and the log:
    // no Flush acks them.
    fixture.append(1);
    refuses_to_flush(&fixture);
    fixture.append(0);
    let index_path = fixture.config.index_path.as_ref().unwrap();
    let files = recovery_files(index_path);
    let segments = segment_dirs(index_path);
    let texts = sorted_texts(&fixture.node);
    assert_eq!(texts.len(), 4);

    refused_by_name(&fixture, false);
    refused_by_name(&fixture, true);
    assert_eq!(recovery_files(index_path), files);
    assert_eq!(segment_dirs(index_path), segments);
    assert!(!default_work_dir(index_path).exists());
    assert_eq!(sorted_texts(&fixture.node), texts);

    // The resolution the refusal names keeps every row, the rows written
    // after the marker was left included: the shard flushes them, opens on
    // all of them, and the same request then runs.
    remove_the_stale_marker(index_path);
    fixture.node.flush_index().unwrap();
    let stopped = NodeServiceImpl::new(None, NodeConfig::default());
    drop(std::mem::replace(&mut fixture.node, stopped));
    fixture.node = NodeServiceImpl::open(fixture.config.clone(), None).unwrap();
    assert_eq!(sorted_texts(&fixture.node), texts);
    let response = fixture
        .node
        .compact_shard(&CompactShardRequest::default())
        .unwrap();
    assert_eq!(response.rows_after, 4);
    assert_eq!(sorted_texts(&fixture.node), texts);
    let reopened = NodeServiceImpl::open(fixture.config.clone(), None).unwrap();
    assert_eq!(sorted_texts(&reopened), texts);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_marker_with_no_pending_cutover_refuses_a_wal_run() {
    tokio::task::spawn_blocking(run_stale_marker).await.unwrap();
}
