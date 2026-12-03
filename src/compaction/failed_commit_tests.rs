//! On the WAL path, a closing flush that cannot remove the commit marker
//! keeps the cutover pending, and a reopen serves every row a Flush acked.

use super::*;
use crate::compaction::recovery::{CommitFault, FAIL_COMMIT};
use crate::compaction::tests::failed_commit::assert_committed;

/// Every row's text, sorted: a compaction relabels rows.
fn sorted_texts(node: &NodeServiceImpl) -> Vec<String> {
    use crate::pb::node_service_server::NodeService;
    let rows = crate::node::physical_rows(&node.state.read().unwrap());
    let mut texts: Vec<String> = tokio::runtime::Handle::current()
        .block_on(
            node.get_documents(tonic::Request::new(crate::pb::GetDocumentsRequest {
                doc_ids: (0..rows).collect(),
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

fn run_failed_removal() {
    let fixture = Fixture::new();
    fixture.append(0);
    fixture.append(1);
    fixture.node.flush_index().unwrap();
    // Only the closing flush commits on this thread.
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
    let index_path = fixture.config.index_path.as_ref().unwrap();
    assert!(marker_path(index_path).is_file());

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
