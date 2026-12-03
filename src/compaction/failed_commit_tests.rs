//! On the WAL path, a closing flush that cannot remove the commit marker
//! keeps the cutover pending, WAL reads refuse meanwhile, and a reopen
//! serves every row a Flush acked, a rollback's included.

use super::*;
use crate::compaction::recovery::{CommitFault, FAIL_COMMIT};
use crate::compaction::rollback::INTERRUPT_ROLLBACK;
use crate::compaction::tests::failed_commit::{assert_settled, sorted_texts};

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
    assert_settled(index_path);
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

/// A cutover left pending with a delete that only the live-docs sidecar
/// holds, after a Flush whose commit failed too sealed one more row;
/// returns the texts flushed before the run.
fn pending_after_more_seals(fixture: &Fixture) -> Vec<String> {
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
    compact_failing_the_removal(fixture);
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
    flushed
}

/// Stop the fixture's node, as a restart does, and return its config.
fn stop(fixture: &mut Fixture) -> NodeConfig {
    drop(std::mem::replace(
        &mut fixture.node,
        NodeServiceImpl::new(None, NodeConfig::default()),
    ));
    fixture.config.clone()
}

/// The reopened shard serves `flushed`, holds nothing a rollback left, and
/// keeps flushing.
fn assert_rolled_back(fixture: &mut Fixture, config: NodeConfig, flushed: &[String]) {
    fixture.node = NodeServiceImpl::open(config, None).unwrap();
    let index_path = fixture.config.index_path.clone().unwrap();
    assert_eq!(sorted_texts(&fixture.node), flushed);
    assert_settled(&index_path);
    let rewritten = wal::gen_dir(&wal::wal_dir(&index_path), 1);
    assert!(!rewritten.exists(), "the rewritten generation is removed");
    for _ in 0..3 {
        fixture.append(1);
        fixture.node.flush_index().unwrap();
    }
    assert_settled(&index_path);
    assert_eq!(sorted_texts(&fixture.node).len(), flushed.len() + 3);
}

fn run_restart_while_pending() {
    let mut fixture = Fixture::new();
    let flushed = pending_after_more_seals(&fixture);
    let config = stop(&mut fixture);
    assert_rolled_back(&mut fixture, config, &flushed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_while_the_commit_is_pending_rolls_back_to_the_flushed_rows_on_the_wal_path() {
    tokio::task::spawn_blocking(run_restart_while_pending)
        .await
        .unwrap();
}

fn run_interrupted_rollbacks() {
    let mut steps = 1;
    loop {
        let mut fixture = Fixture::new();
        let flushed = pending_after_more_seals(&fixture);
        let config = stop(&mut fixture);
        let index_path = config.index_path.clone().unwrap();
        INTERRUPT_ROLLBACK.with(|left| left.set(Some(steps)));
        let interrupted = std::panic::catch_unwind(|| {
            crate::compaction::recover_interrupted(&index_path);
        })
        .is_err();
        INTERRUPT_ROLLBACK.with(|left| left.set(None));
        assert_eq!(marker_path(&index_path).is_file(), interrupted);
        assert_rolled_back(&mut fixture, config, &flushed);
        if !interrupted {
            // Restoring the sidecar, removing the rewritten generation,
            // restoring the manifest and removing unpublished segments.
            assert_eq!(steps, 5, "a WAL-path rollback has four steps");
            break;
        }
        steps += 1;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rollback_interrupted_after_any_step_runs_again_at_the_next_open_on_the_wal_path() {
    tokio::task::spawn_blocking(run_interrupted_rollbacks)
        .await
        .unwrap();
}
