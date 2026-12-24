//! A fence raised while writes are under way: a write that has not yet
//! taken the gate is refused when it gets it, and `fence_writes` returns
//! only after the writes already holding the gate have landed. Without
//! both, a delete could pass the check, pause, and change a split's
//! source after its children copied it.

use super::*;
use crate::pb::node_service_server::NodeService;
use crate::pb::DeleteDocumentsRequest;

fn delete_request(id: u64) -> Request<DeleteDocumentsRequest> {
    Request::new(DeleteDocumentsRequest {
        doc_ids: vec![id],
        expected_wal_generation: None,
    })
}

async fn loaded(label: &str) -> (NodeConfig, NodeServiceImpl) {
    let label = label.to_string();
    tokio::task::spawn_blocking(move || {
        let (config, node) = wal_shard(&label);
        flush_rows(&node, "row", 4);
        (config, node)
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_paused_before_the_write_is_refused_once_the_fence_is_up() {
    let (config, node) = loaded("fence-paused-delete").await;
    // The delete pauses between its arrival and its write.
    let held = node.mutation_gate.clone().write_owned().await;
    let service = node.clone();
    let delete =
        tokio::spawn(
            async move { NodeService::delete_documents(&service, delete_request(1)).await },
        );
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(
        !delete.is_finished(),
        "the delete did not wait for the gate"
    );
    node.fence_ingest("split of s0 into s0-0 and s0-1".into());
    drop(held);
    let error = delete.await.unwrap().expect_err("a delete after the fence");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error:?}");
    assert!(error.message().contains("split of s0"), "{error:?}");
    assert_eq!(
        served_texts(&node).len(),
        4,
        "the delete landed after the fence"
    );
    drop(node);
    remove_shard(&config);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_fence_waits_for_a_write_under_way() {
    let (config, node) = loaded("fence-waits").await;
    // A write that passed the check and holds the gate.
    let permit = node.write_permit_owned().await.unwrap();
    let fencer = node.clone();
    let fence = tokio::spawn(async move {
        fencer
            .fence_writes("split of s0 into s0-0 and s0-1".into())
            .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(
        !fence.is_finished(),
        "the fence did not wait for the write under way"
    );
    {
        let mut guard = write_shard(&node.state);
        node.delete_documents_locked(&mut guard, &[1], None)
            .unwrap();
    }
    drop(permit);
    fence.await.unwrap();
    assert_eq!(
        served_texts(&node).len(),
        3,
        "the write under way landed before the fence"
    );
    let error = NodeService::delete_documents(&node, delete_request(2))
        .await
        .expect_err("a delete after the fence");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error:?}");
    assert_eq!(served_texts(&node).len(), 3);
    drop(node);
    remove_shard(&config);
}

/// A split copies appends only. A delete that lands right before the fence
/// leaves the shard open: a fence that no split could ever finish would
/// refuse every later write, across restarts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_with_a_deleted_row_is_not_fenced_for_a_split() {
    let (config, node) = loaded("fence-deleted").await;
    NodeService::delete_documents(&node, delete_request(1))
        .await
        .unwrap();
    let refusal = node
        .fence_undeleted("split of s0 into s0-0 and s0-1".into())
        .await
        .unwrap_err();
    assert!(refusal.contains("1 row(s) were deleted"), "{refusal}");
    NodeService::delete_documents(&node, delete_request(2))
        .await
        .unwrap();
    assert_eq!(served_texts(&node).len(), 2);
    drop(node);
    remove_shard(&config);
}
