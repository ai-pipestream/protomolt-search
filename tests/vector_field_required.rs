//! Every vector read names the vector field its shard declares. A shard
//! without a mapped binding declares the name its node was started with.

use pipestream_search::{
    coordinator::CoordinatorServiceImpl,
    harness::{fit_calibration, seeded_index, start_node, start_relay, unit_vectors},
    node::NodeConfig,
    pb::{node_service_client::NodeServiceClient, search_service_server::SearchService, *},
};
use tonic::{Code, Request};

const DIM: usize = 16;
const ROWS: usize = 8;

type Task = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

fn vectors() -> Vec<f32> {
    unit_vectors(ROWS, DIM, 0x0131_0001)
}

/// A plain shard of `ROWS` vectors that declares `field`.
async fn shard(field: &str, slot_offset: u64) -> (String, Task) {
    let vectors = vectors();
    let (shift, scale) = fit_calibration(DIM, 4, &vectors);
    let mut index = seeded_index(DIM, 4, &shift, &scale);
    index.add(&vectors, DIM).unwrap();
    let config = NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        vector_field: field.into(),
        slot_offset,
        ..Default::default()
    };
    start_node(index, config).await
}

fn search(field: &str) -> Request<SearchRequest> {
    Request::new(SearchRequest {
        field: field.into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        vector: vectors()[..DIM].to_vec(),
        k: 4,
        ..Default::default()
    })
}

async fn stop(tasks: impl IntoIterator<Item = Task>) {
    for task in tasks {
        task.abort();
        let _ = task.await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn search_names_the_declared_field_directly_streamed_and_through_a_relay() {
    let (address, node) = shard("title", 0).await;
    let (relay, _, relay_task) = start_relay(vec![address.clone()]).await;
    for target in [address, relay] {
        for streaming in [false, true] {
            let coordinator =
                CoordinatorServiceImpl::new(vec![target.clone()]).with_stream_search(streaming);
            let hits = coordinator
                .search(search("title"))
                .await
                .unwrap_or_else(|error| panic!("{target} streaming={streaming}: {error}"))
                .into_inner()
                .hits;
            assert_eq!(hits.len(), 4, "{target} streaming={streaming}");
            for (field, code) in [
                ("", Code::InvalidArgument),
                ("vector", Code::FailedPrecondition),
                ("Title", Code::FailedPrecondition),
            ] {
                let refused = coordinator.search(search(field)).await.unwrap_err();
                assert_eq!(
                    refused.code(),
                    code,
                    "{target} streaming={streaming} field {field:?}: {refused}"
                );
            }
        }
    }
    stop([node, relay_task]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fleet_whose_shards_declare_different_fields_refuses_either_name() {
    let (first, first_task) = shard("title", 0).await;
    let (second, second_task) = shard("abstract", 1_000).await;
    for streaming in [false, true] {
        let coordinator = CoordinatorServiceImpl::new(vec![first.clone(), second.clone()])
            .with_stream_search(streaming);
        for field in ["title", "abstract"] {
            let refused = coordinator.search(search(field)).await.unwrap_err();
            assert_eq!(
                refused.code(),
                Code::FailedPrecondition,
                "streaming={streaming} field {field}: {refused}"
            );
        }
    }
    stop([first_task, second_task]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_candidate_and_membership_reads_require_the_declared_field() {
    let (address, node) = shard("title", 0).await;
    let mut client = NodeServiceClient::connect(address).await.unwrap();
    let vector = vectors()[..DIM].to_vec();
    for (field, expected) in [
        ("title", None),
        ("", Some(Code::InvalidArgument)),
        ("vector", Some(Code::FailedPrecondition)),
    ] {
        let membership = client
            .resolve_vector_bitmap(VectorBitmapRequest {
                field: field.into(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                visibility: None,
            })
            .await;
        let scores = client
            .vector_rescore(VectorRescoreRequest {
                field: field.into(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                vector: vector.clone(),
                candidate_ids: vec![0, 1],
                ..Default::default()
            })
            .await;
        assert_eq!(membership.err().map(|e| e.code()), expected, "{field:?}");
        assert_eq!(scores.err().map(|e| e.code()), expected, "{field:?}");
    }
    stop([node]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hybrid_and_policy_optimization_refuse_a_request_without_a_field() {
    let (address, node) = shard("title", 0).await;
    let coordinator = CoordinatorServiceImpl::new(vec![address]);
    let hybrid = coordinator
        .hybrid_search(Request::new(HybridSearchRequest {
            text: "word".into(),
            vector: vectors()[..DIM].to_vec(),
            k: 4,
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(hybrid.code(), Code::InvalidArgument, "{hybrid}");
    let optimize = coordinator
        .optimize_dense_policy(Request::new(OptimizeDensePolicyRequest {
            policy_id: "unnamed".into(),
            embedding_model: "test".into(),
            target_recall_ppm: 900_000,
            k: vec![4],
            query_vectors: vectors(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(optimize.code(), Code::InvalidArgument, "{optimize}");
    assert!(
        optimize.message().contains("field"),
        "{}",
        optimize.message()
    );
    stop([node]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn query_boosts_and_boolean_dense_leaves_refuse_an_empty_field() {
    let (address, node) = shard("title", 0).await;
    let coordinator = CoordinatorServiceImpl::new(vec![address]);
    let dense = |id: &str, field: &str, mode: DenseExecutionMode| SearchQuery {
        id: id.into(),
        query: Some(search_query::Query::Dense(DenseQuery {
            field: field.into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            vector: vectors()[..DIM].to_vec(),
            execution_mode: mode as i32,
            ..Default::default()
        })),
    };
    let leaf = |id: &str, field: &str| SelectionQuery {
        node: Some(selection_query::Node::Search(dense(
            id,
            field,
            DenseExecutionMode::Exhaustive,
        ))),
    };
    let boosted = |field: &str| QueryRequest {
        k: 4,
        selection: Some(leaf("dense", "title")),
        boosts: vec![BoostQuery {
            query: Some(dense("boost", field, DenseExecutionMode::Unspecified)),
            ..Default::default()
        }],
        ..Default::default()
    };
    let boolean = |field: &str| QueryRequest {
        k: 4,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Boolean(BooleanQuery {
                must: vec![leaf("dense", field)],
                ..Default::default()
            })),
        }),
        ..Default::default()
    };
    for (shape, build) in [
        ("boost", &boosted as &dyn Fn(&str) -> QueryRequest),
        ("boolean", &boolean),
    ] {
        let served = coordinator.query(Request::new(build("title"))).await;
        assert!(served.is_ok(), "{shape}: {:?}", served.err());
        for (field, code) in [
            ("", Code::InvalidArgument),
            ("vector", Code::FailedPrecondition),
        ] {
            let refused = coordinator
                .query(Request::new(build(field)))
                .await
                .unwrap_err();
            assert_eq!(refused.code(), code, "{shape} {field:?}: {refused}");
        }
    }
    stop([node]).await;
}
