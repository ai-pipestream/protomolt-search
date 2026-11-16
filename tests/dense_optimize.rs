//! `OptimizeDensePolicy` over real HNSW nodes: the sweep measures every
//! cell against the exhaustive technique on this host, binds the policy to
//! the host profile every shard shares, installs it atomically where the
//! coordinator was configured to, and AUTO then routes each request exactly
//! as the measured speeds and recalls say; other hardware fails closed.

mod common;

use common::{start_node, unit_vectors};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::dense_policy::{
    host_fingerprint, local_host_profile, DenseExecutionPolicy, Qualification, RequestKey,
};
use pipestream_search::hnsw::HNSW;
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    search_query, selection_query, AddVectorsRequest, DenseExecutionMode as Mode,
    DenseExecutionShape, DenseQuery, DenseScorePrecision, FlushRequest, OptimizeDensePolicyRequest,
    QueryRequest, SearchQuery, SelectionQuery,
};
use pipestream_search::vector::VectorIndex;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Request;

const DIM: usize = 16;
const PER_SHARD: usize = 1_500;

async fn graph_fleet() -> Vec<String> {
    let corpus = unit_vectors(PER_SHARD * 2, DIM, 0x0971_0001);
    let mut addrs = Vec::new();
    for shard in 0..2 {
        let index = VectorIndex::create(HNSW, DIM, 8).unwrap();
        let config = NodeConfig {
            slot_offset: (shard * PER_SHARD) as u64,
            ..Default::default()
        };
        let (addr, _handle) = start_node(index, config).await;
        let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let rows = &corpus[shard * PER_SHARD * DIM..(shard + 1) * PER_SHARD * DIM];
        tx.send(AddVectorsRequest {
            materialized_rows: Vec::new(),
            vectors: rows.to_vec(),
            dim: DIM as u32,
        })
        .await
        .unwrap();
        drop(tx);
        client.add_vectors(ReceiverStream::new(rx)).await.unwrap();
        client.flush(FlushRequest {}).await.unwrap();
        addrs.push(addr);
    }
    addrs
}

fn optimize_request(install: bool) -> OptimizeDensePolicyRequest {
    OptimizeDensePolicyRequest {
        policy_id: "graph-optimized".into(),
        embedding_model: "test".into(),
        target_recall_ppm: 900_000,
        k: vec![10, 100],
        query_vectors: unit_vectors(8, DIM, 0x0971_0002),
        max_runtime_ms: 120_000,
        install,
        ..Default::default()
    }
}

fn auto(k: u32) -> QueryRequest {
    QueryRequest {
        k,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Search(SearchQuery {
                id: "vec".into(),
                query: Some(search_query::Query::Dense(DenseQuery {
                    vector: unit_vectors(1, DIM, 0x0971_0003),
                    execution_mode: Mode::Auto as i32,
                    ..Default::default()
                })),
            })),
        }),
        ..Default::default()
    }
}

/// What the measured policy says AUTO must do for `k` on this fleet.
fn expected(policy: &DenseExecutionPolicy, k: u32) -> Option<u32> {
    match policy.qualify(RequestKey {
        k,
        candidate_depth: 0,
        filter_selectivity_ppm: 1_000_000,
        output_precision: DenseScorePrecision::Fp32,
        shape: DenseExecutionShape::Unary,
    }) {
        Qualification::Qualified(hit) => Some(hit.point.candidates),
        Qualification::Unqualified(_) => None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn optimize_measures_installs_and_auto_routes_as_measured() {
    let addrs = graph_fleet().await;
    let dir = std::env::temp_dir().join(format!("dense-optimize-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("policy.binpb");
    let unconfigured = CoordinatorServiceImpl::new(addrs.clone());
    let refused =
        SearchService::optimize_dense_policy(&unconfigured, Request::new(optimize_request(true)))
            .await
            .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    let coordinator =
        CoordinatorServiceImpl::new(addrs).with_dense_execution_policy_at(path.clone(), None);
    let response =
        SearchService::optimize_dense_policy(&coordinator, Request::new(optimize_request(true)))
            .await
            .unwrap()
            .into_inner();
    assert!(response.installed && !response.truncated);
    assert!(response.cells_measured >= 2);
    let document = response.policy.unwrap();
    assert_eq!(
        document.hardware_fingerprint,
        host_fingerprint(&local_host_profile())
    );
    assert_eq!(document.host, Some(local_host_profile()));
    let installed = DenseExecutionPolicy::load(&path).unwrap();
    assert_eq!(installed.document(), &document);
    assert_eq!(installed.fingerprint(), response.policy_fingerprint);
    for point in &document.points {
        assert!(point.approximate_p50_us > 0 && point.exhaustive_p50_us > 0);
        assert!(point.approximate_p99_us >= point.approximate_p50_us);
    }
    for k in [10, 100] {
        let outcome = coordinator
            .query(Request::new(auto(k)))
            .await
            .unwrap()
            .into_inner()
            .dense_execution
            .unwrap();
        match expected(&installed, k) {
            Some(depth) => {
                assert!(outcome.policy_qualified, "k={k}");
                assert_eq!(outcome.candidate_depth, depth, "k={k}");
                assert_eq!(outcome.policy_id, "graph-optimized");
            }
            None => {
                assert_eq!(outcome.resolved_mode, Mode::Exhaustive as i32, "k={k}");
                assert!(outcome.fallback_reason.contains("faster"), "k={k}");
            }
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_fleets_hardware_does_not_inherit_the_policy() {
    let addrs = graph_fleet().await;
    let coordinator = CoordinatorServiceImpl::new(addrs.clone());
    let mut document =
        SearchService::optimize_dense_policy(&coordinator, Request::new(optimize_request(false)))
            .await
            .unwrap()
            .into_inner()
            .policy
            .unwrap();
    for point in &mut document.points {
        point.approximate_p50_us = 1;
        point.measured_recall_ppm = 1_000_000;
    }
    let mut other = local_host_profile();
    other.cpu_model = "another fleet's processor".into();
    document.hardware_fingerprint = host_fingerprint(&other);
    document.host = Some(other);
    let policy = DenseExecutionPolicy::from_document(document).unwrap();
    let drifts = pipestream_search::metrics::dense_policy_drift_total();
    let foreign = CoordinatorServiceImpl::new(addrs).with_dense_execution_policy(policy);
    let outcome = foreign
        .query(Request::new(auto(10)))
        .await
        .unwrap()
        .into_inner()
        .dense_execution
        .unwrap();
    assert_eq!(outcome.resolved_mode, Mode::Exhaustive as i32);
    assert!(
        outcome.fallback_reason.contains("hardware_fingerprint"),
        "{}",
        outcome.fallback_reason
    );
    assert!(pipestream_search::metrics::dense_policy_drift_total() > drifts);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn requested_k_bands_are_deduplicated_and_must_fit_the_corpus() {
    let coordinator = CoordinatorServiceImpl::new(graph_fleet().await);
    let optimize = |k: Vec<u32>| OptimizeDensePolicyRequest {
        k,
        ..optimize_request(false)
    };
    let unfit = SearchService::optimize_dense_policy(&coordinator, Request::new(optimize(vec![0])))
        .await
        .unwrap_err();
    assert_eq!(
        unfit.code(),
        tonic::Code::InvalidArgument,
        "{}",
        unfit.message()
    );
    let once = SearchService::optimize_dense_policy(&coordinator, Request::new(optimize(vec![10])))
        .await
        .unwrap()
        .into_inner();
    let twice = optimize(vec![10, 10, 1_000_000]);
    let twice = SearchService::optimize_dense_policy(&coordinator, Request::new(twice))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(twice.cells_measured, once.cells_measured);
}

/// The runtime bound holds inside a query, not only between queries: a
/// bound no query can meet ends the sweep with nothing measured.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn max_runtime_bounds_every_query_of_the_sweep() {
    let coordinator = CoordinatorServiceImpl::new(graph_fleet().await);
    let request = OptimizeDensePolicyRequest {
        max_runtime_ms: 1,
        query_vectors: unit_vectors(64, DIM, 0x0971_0004),
        ..optimize_request(false)
    };
    let started = std::time::Instant::now();
    let error = SearchService::optimize_dense_policy(&coordinator, Request::new(request))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
}
