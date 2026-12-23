//! Every vector read names the embedding model its query vector came from.
//! The coordinator refuses a read without one before any fan-out, and each
//! shard refuses a model its vector field does not hold, naming both. A
//! shard that declares no embedding cannot confirm any model and refuses
//! every vector read.

mod common;

use common::{fit_calibration, start_node, unit_vectors};
use pipestream_search::analyzer::NATIVE_ANALYSIS_BACKEND;
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::{seeded_index, stated_embedding};
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    search_query, selection_query, AddVectorsRequest, BooleanQuery, DenseExecutionMode as Mode,
    DenseQuery, HybridSearchRequest, QueryRequest, SearchQuery, SearchRequest, SelectionQuery,
};
use tonic::{Code, Request};

const DIM: usize = 16;
const ROWS: usize = 12;

type Node = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

/// One shard started with `config`, holding `ROWS` vectors.
async fn shard(config: NodeConfig) -> (CoordinatorServiceImpl, Node) {
    let corpus = unit_vectors(ROWS, DIM, 0x392B_0001);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let (addr, handle) = start_node(seeded_index(DIM, 4, &shift, &scale), config).await;
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    let batch = AddVectorsRequest {
        materialized_rows: Vec::new(),
        vectors: corpus,
        dim: DIM as u32,
    };
    client
        .add_vectors(tokio_stream::iter([batch]))
        .await
        .unwrap();
    let coordinator = CoordinatorServiceImpl::new(vec![addr])
        .with_bm25(Some(NATIVE_ANALYSIS_BACKEND.into()), Default::default());
    (coordinator, handle)
}

fn query_vector() -> Vec<f32> {
    unit_vectors(1, DIM, 0x392B_0002)
}

fn dense(model: &str) -> DenseQuery {
    DenseQuery {
        field: "vector".into(),
        embedding_model: model.into(),
        vector: query_vector(),
        execution_mode: Mode::Exhaustive as i32,
        ..Default::default()
    }
}

fn leaf(id: &str, query: DenseQuery) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: id.into(),
            query: Some(search_query::Query::Dense(query)),
        })),
    }
}

/// The vector reads a client can make, each naming `model`.
async fn reads(
    coordinator: &CoordinatorServiceImpl,
    model: &str,
) -> Vec<(&'static str, tonic::Status)> {
    let mut refused = Vec::new();
    let search = SearchRequest {
        field: "vector".into(),
        embedding_model: model.into(),
        k: 3,
        vector: query_vector(),
        ..Default::default()
    };
    if let Err(status) = coordinator.search(Request::new(search)).await {
        refused.push(("Search", status));
    }
    let hybrid = HybridSearchRequest {
        text: "alpha".into(),
        analysis: Some(pipestream_search::analyzer::body_spec()),
        field: "vector".into(),
        embedding_model: model.into(),
        k: 3,
        vector: query_vector(),
        ..Default::default()
    };
    if let Err(status) = coordinator.hybrid_search(Request::new(hybrid)).await {
        refused.push(("HybridSearch", status));
    }
    let query = QueryRequest {
        k: 3,
        selection: Some(leaf("vec", dense(model))),
        ..Default::default()
    };
    if let Err(status) = coordinator.query(Request::new(query)).await {
        refused.push(("Query dense leaf", status));
    }
    let boolean = QueryRequest {
        k: 3,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Boolean(BooleanQuery {
                must: vec![leaf("vec", dense(model))],
                ..Default::default()
            })),
        }),
        ..Default::default()
    };
    if let Err(status) = coordinator.query(Request::new(boolean)).await {
        refused.push(("Query boolean dense leaf", status));
    }
    refused
}

#[tokio::test]
async fn reads_that_name_the_fields_model_are_served() {
    let (coordinator, _node) = shard(stated_embedding("model-a", DIM)).await;
    let refused = reads(&coordinator, "model-a").await;
    assert!(refused.is_empty(), "{refused:?}");
}

#[tokio::test]
async fn a_read_naming_another_model_is_refused_with_both_named() {
    let (coordinator, _node) = shard(stated_embedding("model-a", DIM)).await;
    let refused = reads(&coordinator, "model-b").await;
    assert_eq!(refused.len(), 4, "{refused:?}");
    for (read, status) in refused {
        assert_eq!(status.code(), Code::FailedPrecondition, "{read}: {status}");
        for needle in ["model-a", "model-b"] {
            assert!(status.message().contains(needle), "{read}: {status}");
        }
    }
}

#[tokio::test]
async fn a_read_naming_no_model_is_refused_before_any_shard_is_asked() {
    let (coordinator, _node) = shard(stated_embedding("model-a", DIM)).await;
    let refused = reads(&coordinator, "").await;
    assert_eq!(refused.len(), 4, "{refused:?}");
    for (read, status) in refused {
        assert_eq!(status.code(), Code::InvalidArgument, "{read}: {status}");
        assert!(
            status.message().contains("embedding_model"),
            "{read}: {status}"
        );
    }
}

#[tokio::test]
async fn a_shard_that_declares_no_embedding_refuses_every_model() {
    let (coordinator, _node) = shard(NodeConfig::default()).await;
    let refused = reads(&coordinator, "model-a").await;
    assert_eq!(refused.len(), 4, "{refused:?}");
    for (read, status) in refused {
        assert_eq!(status.code(), Code::FailedPrecondition, "{read}: {status}");
        assert!(
            status.message().contains("declares no embedding")
                && status.message().contains("model-a"),
            "{read}: {status}"
        );
    }
}

#[tokio::test]
async fn a_shard_refuses_a_direct_read_naming_another_model() {
    use pipestream_search::pb::{search_shard_request, SearchShardRequest, StartShardSearch};
    let corpus = unit_vectors(ROWS, DIM, 0x392B_0001);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let (addr, _node) = start_node(
        seeded_index(DIM, 4, &shift, &scale),
        stated_embedding("model-a", DIM),
    )
    .await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let start = |model: &str| SearchShardRequest {
        payload: Some(search_shard_request::Payload::Start(StartShardSearch {
            vector_field: "vector".into(),
            embedding_model: model.into(),
            k: 3,
            vector: query_vector(),
            ..Default::default()
        })),
    };
    for (model, code) in [
        ("model-b", Code::FailedPrecondition),
        ("", Code::InvalidArgument),
    ] {
        let outcome = match client
            .search_shard(tokio_stream::iter([start(model)]))
            .await
        {
            Err(status) => status,
            Ok(stream) => {
                let mut stream = stream.into_inner();
                loop {
                    match stream.message().await {
                        Err(status) => break status,
                        Ok(Some(_)) => continue,
                        Ok(None) => panic!("the shard served a read naming {model:?}"),
                    }
                }
            }
        };
        assert_eq!(outcome.code(), code, "{model:?}: {outcome}");
    }
}
