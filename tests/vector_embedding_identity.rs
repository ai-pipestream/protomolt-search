//! A collection holds one embedding. Shards state the model their
//! vector field holds, a dense query over shards that state different ones
//! (or one that states none) is refused naming both, and a dense policy
//! binds to the model the shards state.

mod common;
#[path = "common/scratch.rs"]
mod scratch;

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

/// A dense query whose vector came from `model-a`, the model these
/// fleets' first shard declares.
async fn dense_query(coordinator: &CoordinatorServiceImpl) -> Result<usize, tonic::Status> {
    let mut selection = common::dense_selection(
        "vec",
        unit_vectors(1, DIM, 0x392A_0002),
        Mode::Exhaustive as i32,
        Precision::Quantized as i32,
    );
    if let Some(pipestream_search::pb::selection_query::Node::Search(search)) = &mut selection.node
    {
        if let Some(pipestream_search::pb::search_query::Query::Dense(dense)) = &mut search.query {
            dense.embedding_model = "model-a".into();
        }
    }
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

/// A shard whose vectors are 16 wide, declared as an 8-dimension
/// embedding: the serving binary's startup check and a reopen of the
/// persisted shard both refuse it, naming both widths.
#[tokio::test]
async fn a_declared_width_other_than_the_vectors_held_refuses_to_start() {
    use pipestream_search::node::NodeServiceImpl;
    let corpus = unit_vectors(PER_SHARD, DIM, 0x392A_0101);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let filled = || {
        let mut index = seeded_index(DIM, 4, &shift, &scale);
        index.add(&corpus, DIM).unwrap();
        index
    };
    let names_both = |message: &str| {
        assert!(
            message.contains("16 dimensions") && message.contains("its 8 dimensions"),
            "{message}"
        );
    };
    let prebuilt = NodeServiceImpl::new(Some(filled()), stated_embedding("model-a", 8));
    names_both(
        prebuilt
            .check_declared_vector_field()
            .unwrap_err()
            .message(),
    );

    let dir = scratch::scratch_path(&format!("declared-width-{}", std::process::id()));
    std::fs::create_dir_all(&*dir).unwrap();
    let at = |dims: usize| NodeConfig {
        index_path: Some(dir.join("shard.vector")),
        wal: false,
        ..stated_embedding("model-a", dims)
    };
    let exact =
        pipestream_search::exact_vectors::ExactVectorStore::from_values(DIM, corpus.clone())
            .unwrap();
    let written = NodeServiceImpl::new(Some(filled()), at(DIM))
        .with_exact_vectors(Some(exact))
        .unwrap();
    written.check_declared_vector_field().unwrap();
    written.flush_index().unwrap();
    drop(written);
    match NodeServiceImpl::open(at(8), None) {
        Ok(_) => panic!("a shard of 16-wide vectors opened as an 8-dimension embedding"),
        Err(message) => names_both(&message),
    }
    let reopened = NodeServiceImpl::open(at(DIM), None).unwrap();
    assert_eq!(
        reopened.config().vector_embedding.as_ref().map(|e| e.dims),
        Some(DIM as u32)
    );
}
