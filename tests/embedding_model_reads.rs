//! Every vector read names the embedding model its query vector came from.
//! The coordinator refuses a read without one before any fan-out, and each
//! shard refuses a model its vector field does not hold, naming both. A
//! shard that declares no embedding cannot confirm any model and refuses
//! every vector read.

mod common;

use common::{fit_calibration, start_node, unit_vectors};
use pipestream_search::analyzer::NATIVE_ANALYSIS_BACKEND;
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::TEST_MODEL;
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
    // The shard opens holding its rows: a shard that states no embedding
    // takes no AddVectors, and these tests are about reads.
    let mut index = seeded_index(DIM, 4, &shift, &scale);
    index.add(&corpus, DIM).unwrap();
    let (addr, handle) = start_node(index, config).await;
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
    // The coordinator's only shard address has nothing listening, so a
    // read that reached a shard would fail UNAVAILABLE: INVALID_ARGUMENT
    // naming embedding_model can only come from the coordinator's check.
    let dead = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = format!("http://{}", dead.local_addr().unwrap());
    drop(dead);
    let coordinator = CoordinatorServiceImpl::new(vec![addr])
        .with_bm25(Some(NATIVE_ANALYSIS_BACKEND.into()), Default::default());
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

/// A Matryoshka node whose active tier is 8, declaring `embedding` and
/// holding two 16-wide rows, or declaring none and holding no rows.
async fn matryoshka_node(
    embedding: Option<pipestream_search::pb::VectorEmbedding>,
) -> std::sync::Arc<pipestream_search::node::NodeServiceImpl> {
    use pipestream_search::node::NodeServiceImpl;
    let node = std::sync::Arc::new(NodeServiceImpl::new(
        None,
        NodeConfig {
            vector_embedding: embedding.clone(),
            matryoshka_prefix_dims: vec![8, 16],
            matryoshka_active_dim: Some(8),
            ..Default::default()
        },
    ));
    let (shift, scale) = fit_calibration(8, 4, &unit_vectors(8, 8, 99));
    let mut link = pipestream_search::link::NodeLink::local(std::sync::Arc::clone(&node));
    link.configure_vector_backend(pipestream_search::harness::embedded_backend_request(
        8, 4, &shift, &scale,
    ))
    .await
    .unwrap();
    // A node that declares no embedding takes no vectors; its refusal of a
    // rescore comes before it reads any.
    if let Some(embedding) = embedding {
        link.add_vectors(tokio_stream::iter([AddVectorsRequest::vectors_only(
            unit_vectors(2, 16, 0x392B_0003),
            16,
            &embedding.model,
        )]))
        .await
        .unwrap();
    }
    node
}

/// A Matryoshka rescore scores retained full-width vectors against the
/// query vector, so it names the field and model like any vector read:
/// served on the matching model, refused on another (both named) and on
/// none, and refused by a node that declares no embedding. Over the wire
/// and through the coordinator's shortlist path alike.
#[tokio::test]
async fn a_matryoshka_rescore_names_its_model() {
    use pipestream_search::pb::RescoreMatryoshkaRequest;
    let node = matryoshka_node(pipestream_search::harness::test_embedding(16)).await;
    let (addr, _server) = pipestream_search::harness::serve_node((*node).clone()).await;
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    let ask = |model: &str| RescoreMatryoshkaRequest {
        tier_dim: 16,
        query: unit_vectors(1, 16, 0x392B_0004),
        doc_ids: vec![0, 1],
        vector_field: "vector".into(),
        embedding_model: model.into(),
    };
    let served = client
        .rescore_matryoshka(ask(TEST_MODEL))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(served.scores.len(), 2);
    let other = client.rescore_matryoshka(ask("model-b")).await.unwrap_err();
    assert_eq!(other.code(), Code::FailedPrecondition, "{other}");
    for needle in [TEST_MODEL, "model-b"] {
        assert!(other.message().contains(needle), "{other}");
    }
    let none = client.rescore_matryoshka(ask("")).await.unwrap_err();
    assert_eq!(none.code(), Code::InvalidArgument, "{none}");
    assert!(none.message().contains("embedding_model"), "{none}");

    let shortlist = [(0, 1.0), (1, 0.5)];
    let coordinator =
        CoordinatorServiceImpl::new(vec![addr]).with_vector_field("vector", "model-b");
    let refused = coordinator
        .rescore_matryoshka_shortlist(&shortlist, &unit_vectors(1, 16, 0x392B_0004), 16, 0)
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition, "{refused}");
    assert!(refused.message().contains("model-b"), "{refused}");

    let silent = matryoshka_node(None).await;
    let unconfirmed = silent
        .rescore_matryoshka_tier(
            pipestream_search::node::MatryoshkaRead {
                field: "vector",
                model: TEST_MODEL,
                tier_dim: 16,
            },
            &unit_vectors(1, 16, 0x392B_0004),
            &[0, 1],
        )
        .unwrap_err();
    assert_eq!(
        unconfirmed.code(),
        Code::FailedPrecondition,
        "{unconfirmed}"
    );
    assert!(
        unconfirmed.message().contains("declares no embedding"),
        "{unconfirmed}"
    );
}
