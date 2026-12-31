//! The shards a node placed, when its process ends in order and starts again.

use tonic::Request;

use crate::harness::{embedded_backend_request, test_embedding, unit_vectors};
use crate::node::{NodeConfig, NodeServiceImpl};
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::node_service_server::NodeService;
use crate::pb::{AddDocumentsRequest, AddVectorsRequest, HealthRequest};

use super::placed_tests::{agent_with, data_dir, eventually, place, tcp_free};
use super::ServedShard;

const DIM: usize = 8;

fn template() -> NodeConfig {
    NodeConfig {
        analysis_addr: Some(crate::analyzer::NATIVE_ANALYSIS_BACKEND.to_string()),
        vector_embedding: test_embedding(DIM),
        ..Default::default()
    }
}

/// Vectors, document slots and documents that a search can find.
async fn counts(node: &NodeServiceImpl) -> (u64, u64, u64) {
    let health = node.health(Request::new(HealthRequest {})).await.unwrap();
    let health = health.into_inner();
    (health.num_vectors, health.document_slots, health.bm25_docs)
}

/// Write a whole row and one that waits for its vector.
async fn write_two_rows(port: u16) {
    let mut client = NodeServiceClient::connect(format!("http://127.0.0.1:{port}"))
        .await
        .unwrap();
    let calibration = embedded_backend_request(DIM, 4, &[0.0; DIM], &[1.0; DIM]);
    client.configure_vector_backend(calibration).await.unwrap();
    let document = AddDocumentsRequest {
        text: "two calls".to_string(),
        analysis: Some(crate::analyzer::body_spec()),
        ..Default::default()
    };
    let vector = AddVectorsRequest::vectors_only(
        unit_vectors(1, DIM, 1),
        DIM as u32,
        crate::harness::TEST_MODEL,
    );
    let documents = tokio_stream::iter([document.clone(), document]);
    client.add_documents(documents).await.unwrap();
    let vectors = crate::harness::beside(&client, tokio_stream::iter([vector])).await;
    client.add_vectors(vectors).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_placed_shard_has_its_rows_after_a_restart() {
    let dir = data_dir("stop-rows");
    let configured = NodeServiceImpl::new(None, NodeConfig::default());
    let configured = ServedShard::configured("s0", configured, "127.0.0.1:1", None);
    let before = agent_with(&dir, 0, vec![configured], template());
    let port = place(&before, "r0").await.unwrap();
    before.takes_writes_for(&["r0"]);
    write_two_rows(port).await;
    before.stop();
    let placed = before.placed_nodes();
    assert_eq!(placed.len(), 1, "the binary flushes the configured one");
    let last = placed[0].flush_before_exit().await;
    last.flushed.as_ref().unwrap();
    assert_eq!((last.unsealed, &last.kept), (2, &Ok(())));
    eventually("the stopped agent's listener closes", || tcp_free(port)).await;

    let after = agent_with(&dir, 0, Vec::new(), template());
    assert_eq!(after.open_placed().await.unwrap(), ["r0"]);
    let restoration = after.shards().get_mut("r0").unwrap().restoration.take();
    restoration.expect("nobody has to ask").await.unwrap();
    let node = after.served("r0").unwrap().node;
    assert_eq!(counts(&node).await, (1, 2, 2));
    after.stop();
    let _ = std::fs::remove_dir_all(&dir);
}
