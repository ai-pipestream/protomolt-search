//! A collection holds one embedding. Shards state the model their
//! vector field holds, a dense query over shards that state different ones
//! (or one that states none) is refused naming both, and a dense policy
//! binds to the model the shards state.

mod common;

use common::{fit_calibration, start_node, unit_vectors};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::{seeded_index, stated_embedding};
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    AddVectorsRequest, DenseExecutionMode as Mode, DensePrecisionRequest as Precision, QueryRequest,
};
use tonic::Request;

const DIM: usize = 16;
const PER_SHARD: usize = 8;

type Node = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

/// One shard per config, each holding `PER_SHARD` vectors.
async fn fleet(configs: Vec<NodeConfig>) -> (CoordinatorServiceImpl, Vec<Node>) {
    let corpus = unit_vectors(PER_SHARD * configs.len(), DIM, 0x392A_0001);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let mut addrs = Vec::new();
    let mut handles = Vec::new();
    for (shard, config) in configs.into_iter().enumerate() {
        let config = NodeConfig {
            slot_offset: (shard * PER_SHARD) as u64,
            ..config
        };
        let (addr, handle) = start_node(seeded_index(DIM, 4, &shift, &scale), config).await;
        let rows = corpus[shard * PER_SHARD * DIM..(shard + 1) * PER_SHARD * DIM].to_vec();
        let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
        let batch = AddVectorsRequest {
            materialized_rows: Vec::new(),
            vectors: rows,
            dim: DIM as u32,
        };
        client
            .add_vectors(tokio_stream::iter([batch]))
            .await
            .unwrap();
        addrs.push(addr);
        handles.push(handle);
    }
    (CoordinatorServiceImpl::new(addrs), handles)
}

async fn dense_query(coordinator: &CoordinatorServiceImpl) -> Result<usize, tonic::Status> {
    let selection = common::dense_selection(
        "vec",
        unit_vectors(1, DIM, 0x392A_0002),
        Mode::Exhaustive as i32,
        Precision::Quantized as i32,
    );
    let request = QueryRequest {
        k: 5,
        selection: Some(selection),
        ..Default::default()
    };
    coordinator
        .query(Request::new(request))
        .await
        .map(|reply| reply.into_inner().hits.len())
}

#[tokio::test]
async fn shards_that_state_one_embedding_serve_and_report_it() {
    let (coordinator, _handles) = fleet(vec![
        stated_embedding("model-a", DIM),
        stated_embedding("model-a", DIM),
    ])
    .await;
    assert_eq!(dense_query(&coordinator).await.unwrap(), 5);
    let live = coordinator.live_dense_identity().await.unwrap();
    assert_eq!(
        live.embedding.map(|embedding| embedding.model),
        Some("model-a".to_string())
    );
}

#[tokio::test]
async fn shards_that_state_different_embeddings_refuse_a_dense_query() {
    let (coordinator, _handles) = fleet(vec![
        stated_embedding("model-a", DIM),
        stated_embedding("model-b", DIM),
    ])
    .await;
    let refused = dense_query(&coordinator).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    for needle in ["\"model-a\"", "\"model-b\"", "shard 1"] {
        assert!(refused.message().contains(needle), "{refused}");
    }
}

#[tokio::test]
async fn a_shard_that_states_no_embedding_does_not_pass_for_the_others_model() {
    let (coordinator, _handles) = fleet(vec![
        stated_embedding("model-a", DIM),
        NodeConfig::default(),
    ])
    .await;
    let refused = dense_query(&coordinator).await.unwrap_err();
    assert!(
        refused.message().contains("no embedding") && refused.message().contains("\"model-a\""),
        "{refused}"
    );
}
