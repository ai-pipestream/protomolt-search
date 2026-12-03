//! On the WAL path, a closing flush that cannot remove the commit marker
//! keeps the cutover pending, WAL reads refuse meanwhile, and a reopen
//! serves every row a Flush acked.

use super::*;
use crate::compaction::recovery::{CommitFault, FAIL_COMMIT};
use crate::compaction::tests::failed_commit::{assert_committed, sorted_texts};

/// Run a compaction whose closing flush cannot remove the marker. Only
/// the closing flush commits on this thread.
pub(super) fn compact_failing_the_removal(fixture: &Fixture) {
    FAIL_COMMIT.with(|fail| fail.set(Some(CommitFault::Removal)));
    let status = fixture
        .node
        .compact_shard(&CompactShardRequest::default())
        .expect_err("the closing flush fails its commit");
    assert_eq!(FAIL_COMMIT.with(std::cell::Cell::take), None);
    assert_eq!(status.code(), tonic::Code::Internal, "{status}");
    assert!(
        status.message().contains("complete compaction cutover"),
        "{status}"
    );
    assert!(marker_path(fixture.config.index_path.as_ref().unwrap()).is_file());
}

fn run_failed_removal() {
    let fixture = Fixture::new();
    fixture.append(0);
    fixture.append(1);
    fixture.node.flush_index().unwrap();
    compact_failing_the_removal(&fixture);
    let index_path = fixture.config.index_path.as_ref().unwrap();

    fixture.node.flush_index().unwrap();
    fixture.append(0);
    fixture.node.flush_index().unwrap();
    let texts = sorted_texts(&fixture.node);
    assert_eq!(texts.len(), 3);
    let reopened = NodeServiceImpl::open(fixture.config.clone(), None).unwrap();
    assert_eq!(sorted_texts(&reopened), texts);
    assert_committed(index_path);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_marker_removal_loses_no_row_a_later_flush_acked_on_the_wal_path() {
    tokio::task::spawn_blocking(run_failed_removal)
        .await
        .unwrap();
}

/// A WAL read while the commit is pending: the records it would hand out
/// live in the generation the next open would remove.
fn read_wal_from(node: &NodeServiceImpl, generation: u64) -> Result<(), Status> {
    use crate::pb::node_service_server::NodeService;
    tokio::runtime::Handle::current()
        .block_on(
            node.read_wal(tonic::Request::new(crate::pb::ReadWalRequest {
                generation,
                after_clock: 0,
            })),
        )
        .map(drop)
}

fn run_restart_while_pending() {
    let fixture = Fixture::new();
    fixture.append(0);
    fixture.append(1);
    fixture.node.flush_index().unwrap();
    // Deleted after its row sealed, so only the live-docs sidecar holds it.
    fixture
        .node
        .delete_documents_locked(&mut fixture.node.state.write().unwrap(), &[0], None)
        .unwrap();
    fixture.node.flush_index().unwrap();
    let flushed = sorted_texts(&fixture.node);
    assert_eq!(flushed, ["replayed tail"]);
    compact_failing_the_removal(&fixture);
    let status = read_wal_from(&fixture.node, 1).expect_err("a pending cutover refuses WAL reads");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
    assert!(
        status.message().contains("pending its closing flush"),
        "{status}"
    );

    fixture.append(0);
    FAIL_COMMIT.with(|fail| fail.set(Some(CommitFault::Removal)));
    fixture
        .node
        .flush_index()
        .expect_err("a Flush retries the pending commit");
    assert_eq!(FAIL_COMMIT.with(std::cell::Cell::take), None);
    let reopened = NodeServiceImpl::open(fixture.config.clone(), None).unwrap();
    assert_eq!(sorted_texts(&reopened), flushed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_while_the_commit_is_pending_rolls_back_to_the_flushed_rows_on_the_wal_path() {
    tokio::task::spawn_blocking(run_restart_while_pending)
        .await
        .unwrap();
}
