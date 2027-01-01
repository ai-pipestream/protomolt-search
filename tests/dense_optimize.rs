//! End-to-end verification for `OptimizeDensePolicy` sweeps, atomic installs,
//! hardware fingerprints, relays, staged bit-plane routing, runtime guards,
//! the FP32 pass, and startup against the policy path.

mod common;
#[path = "dense_optimize/fp32_pass.rs"]
mod fp32_pass;
#[path = "dense_optimize/guards.rs"]
mod guards;
#[path = "dense_optimize/rig.rs"]
mod rig;
#[path = "dense_optimize/staged.rs"]
mod staged;
#[path = "dense_optimize/startup.rs"]
mod startup;

use common::policy::assert_auto_follows;
use common::{start_node, unit_vectors};
use pipestream_search::coordinator::{dense_policy_drifts, CoordinatorServiceImpl, FanoutLimits};
use pipestream_search::dense_policy::{
    fleet_fingerprint, local_host_profile, DenseExecutionPolicy, RequestKey, MIN_MEASURED_QUERIES,
};
use pipestream_search::harness::start_relay;
use pipestream_search::harness::TEST_MODEL;
use pipestream_search::hnsw::HNSW;
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    search_query, selection_query, AddVectorsRequest, DenseCoverage, DenseExecutionMode as Mode,
    DenseExecutionShape, DenseHostProfile, DensePrecisionRequest, DenseQuery, DenseScorePrecision,
    FlushRequest, GetVectorBackendRequest, OptimizeDensePolicyRequest, QueryRequest, SearchQuery,
    SelectionQuery,
};
use pipestream_search::relay::merge_vector_backend;
use pipestream_search::vector::*;
use tonic::{Code, Request};

pub(crate) const DIM: usize = 16;
/// The fewest sample queries a sweep measures.
pub(crate) const SAMPLE: usize = MIN_MEASURED_QUERIES as usize;
const PER_SHARD: usize = 1_500;
pub(crate) type NodeTask = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

pub(crate) async fn send_vectors(addr: &str, vectors: Vec<f32>, dim: usize, flush: bool) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let batches: Vec<AddVectorsRequest> = vectors
        .chunks(10_000 * dim)
        .map(|chunk| AddVectorsRequest::vectors_only(chunk.to_vec(), dim as u32, TEST_MODEL))
        .collect();
    pipestream_search::harness::add_vectors(&client, tokio_stream::iter(batches))
        .await
        .unwrap();
    if flush {
        client.flush(FlushRequest {}).await.unwrap();
    }
}

async fn graph_fleet() -> (Vec<String>, Vec<NodeTask>) {
    let corpus = unit_vectors(PER_SHARD * 2, DIM, 0x0971_0001);
    let mut addrs = Vec::new();
    let mut handles = Vec::new();
    for shard in 0..2 {
        let index = VectorIndex::create(HNSW, DIM, 8).unwrap();
        let config = NodeConfig {
            slot_offset: (shard * PER_SHARD) as u64,
            ..pipestream_search::harness::stated_embedding(TEST_MODEL, DIM)
        };
        let (addr, handle) = start_node(index, config).await;
        let rows = corpus[shard * PER_SHARD * DIM..(shard + 1) * PER_SHARD * DIM].to_vec();
        send_vectors(&addr, rows, DIM, true).await;
        addrs.push(addr);
        handles.push(handle);
    }
    (addrs, handles)
}

pub(crate) fn optimize_request(install: bool) -> OptimizeDensePolicyRequest {
    OptimizeDensePolicyRequest {
        field: "vector".into(),
        policy_id: "graph-optimized".into(),
        embedding_model: TEST_MODEL.into(),
        target_recall_ppm: 900_000,
        k: vec![10, 100, 10],
        query_vectors: unit_vectors(SAMPLE, DIM, 0x0971_0002),
        // Far more than a sweep takes, also on a machine with six test programs at once.
        max_runtime_ms: 1_200_000,
        install,
        ..Default::default()
    }
}

pub(crate) fn auto_query(k: u32, dim: usize, precision: DensePrecisionRequest) -> QueryRequest {
    QueryRequest {
        k,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Search(SearchQuery {
                id: "vec".into(),
                query: Some(search_query::Query::Dense(DenseQuery {
                    field: "vector".into(),
                    embedding_model: TEST_MODEL.into(),
                    vector: unit_vectors(1, dim, 0x0971_0003),
                    execution_mode: Mode::Auto as i32,
                    precision: precision as i32,
                    ..Default::default()
                })),
            })),
        }),
        ..Default::default()
    }
}

fn route_key(k: u32, shape: DenseExecutionShape) -> RequestKey {
    RequestKey {
        k,
        candidate_depth: 0,
        filter_selectivity_ppm: 1_000_000,
        output_precision: DenseScorePrecision::Fp32,
        shape,
    }
}

async fn run_auto(
    coord: &CoordinatorServiceImpl,
    k: u32,
) -> pipestream_search::pb::DenseExecutionOutcome {
    let req = auto_query(k, DIM, DensePrecisionRequest::Auto);
    coord
        .query(Request::new(req))
        .await
        .unwrap()
        .into_inner()
        .dense_execution
        .unwrap()
}

/// A coordinator pinned to unary graph searches installs its own policy and
/// routes auto queries by the unary key.
async fn auto_routes_unary(addrs: &[String], dir: &std::path::Path) {
    let path = dir.join("policy-unary.binpb");
    let coordinator = CoordinatorServiceImpl::new(addrs.to_vec())
        .with_stream_hnsw(false)
        .with_dense_execution_policy_at(path.clone(), None);
    let response =
        SearchService::optimize_dense_policy(&coordinator, Request::new(optimize_request(true)))
            .await
            .unwrap()
            .into_inner();
    assert!(response.installed);
    let installed = DenseExecutionPolicy::load(&path).unwrap();
    for k in [10, 100] {
        let out = run_auto(&coordinator, k).await;
        assert_auto_follows(&installed, route_key(k, DenseExecutionShape::Unary), &out);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn optimize_measures_installs_and_auto_routes_on_unary_and_streaming() {
    let (addrs, handles) = graph_fleet().await;
    let dir = std::env::temp_dir().join(format!("dense-optimize-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("policy.binpb");
    let unconfigured = CoordinatorServiceImpl::new(addrs.clone());
    let refused =
        SearchService::optimize_dense_policy(&unconfigured, Request::new(optimize_request(true)))
            .await
            .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);

    let coordinator = CoordinatorServiceImpl::new(addrs.clone())
        .with_dense_execution_policy_at(path.clone(), None);
    let response =
        SearchService::optimize_dense_policy(&coordinator, Request::new(optimize_request(true)))
            .await
            .unwrap()
            .into_inner();
    assert!(response.installed && response.cells_measured >= 2);
    let document = response.policy.unwrap();
    assert_eq!(
        document.hardware_fingerprint,
        fleet_fingerprint(&[local_host_profile()])
    );
    assert_eq!(document.node_count, 2);
    assert_eq!(document.hosts.len(), 2);
    assert!(document
        .points
        .iter()
        .all(|p| match Mode::try_from(p.mode) {
            Ok(Mode::Balanced) => {
                p.filter_strategy
                    == pipestream_search::pb::DenseFilterStrategy::EnumerateSmall as i32
            }
            Ok(Mode::Fast) => {
                p.filter_strategy == pipestream_search::pb::DenseFilterStrategy::Speed as i32
            }
            _ => false,
        }));
    let installed = DenseExecutionPolicy::load(&path).unwrap();
    assert_eq!(installed.fingerprint(), response.policy_fingerprint);
    assert_eq!(installed.policy_id(), "graph-optimized");
    for k in [10, 100] {
        let out = run_auto(&coordinator, k).await;
        assert_auto_follows(
            &installed,
            route_key(k, DenseExecutionShape::Streaming),
            &out,
        );
    }
    auto_routes_unary(&addrs, &dir).await;

    let streaming = CoordinatorServiceImpl::new(addrs).with_stream_search(true);
    for (stream_hnsw, shape) in [
        (true, DenseExecutionShape::Streaming),
        (false, DenseExecutionShape::Unary),
    ] {
        let coordinator = streaming.clone().with_stream_hnsw(stream_hnsw);
        let request = Request::new(optimize_request(false));
        let measured = SearchService::optimize_dense_policy(&coordinator, request).await;
        let points = measured.unwrap().into_inner().policy.unwrap().points;
        assert!(!points.is_empty());
        assert!(points.iter().all(|p| p.shape == shape as i32));
    }
    let _ = std::fs::remove_dir_all(dir);
    for h in handles {
        h.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn optimize_refuses_a_fleet_whose_answers_a_timer_decides() {
    let (addrs, handles) = graph_fleet().await;
    // A hedge races a replica nobody profiled against its primary.
    let hedged = CoordinatorServiceImpl::new(addrs.clone())
        .with_replicas(vec![Some(addrs[1].clone()), None])
        .with_limits(FanoutLimits {
            hedge_delay: Some(std::time::Duration::from_millis(50)),
            ..Default::default()
        });
    let refused =
        SearchService::optimize_dense_policy(&hedged, Request::new(optimize_request(false)))
            .await
            .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert!(
        refused.message().contains("hedges to replicas"),
        "{refused}"
    );
    for h in handles {
        h.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn topology_scale_out_fails_auto_closed_on_corpus_fingerprint_while_host_sets_deduplicate() {
    let local = local_host_profile();
    let local_fp = fleet_fingerprint(std::slice::from_ref(&local));
    assert_eq!(
        local_fp,
        fleet_fingerprint(&[local.clone(), local.clone(), local]),
        "homogeneous host sets produce identical hardware_fingerprint regardless of shard count"
    );

    let (addrs, mut handles) = graph_fleet().await;
    let (relay_addr, _relay, relay_handle) = start_relay(addrs.clone()).await;
    let relay_coord = CoordinatorServiceImpl::new(vec![relay_addr]);
    let relay_doc =
        SearchService::optimize_dense_policy(&relay_coord, Request::new(optimize_request(false)))
            .await
            .unwrap()
            .into_inner()
            .policy
            .unwrap();
    assert_eq!(relay_doc.hardware_fingerprint, local_fp);
    assert_eq!(relay_doc.node_count, 1);

    let direct_two_shard = CoordinatorServiceImpl::new(addrs.clone())
        .with_dense_execution_policy(DenseExecutionPolicy::from_document(relay_doc).unwrap());
    let relay_to_direct = run_auto(&direct_two_shard, 10).await;
    assert_eq!(relay_to_direct.resolved_mode, Mode::Exhaustive as i32);
    assert!(!relay_to_direct.policy_qualified);
    assert!(relay_to_direct
        .fallback_reason
        .contains("corpus_fingerprint"));
    assert_eq!(dense_policy_drifts(&direct_two_shard), 1);

    let two_shard_base = CoordinatorServiceImpl::new(addrs.clone());
    let two_shard_doc = SearchService::optimize_dense_policy(
        &two_shard_base,
        Request::new(optimize_request(false)),
    )
    .await
    .unwrap()
    .into_inner()
    .policy
    .unwrap();
    let (addr2, h2) = start_node(
        VectorIndex::create(HNSW, DIM, 8).unwrap(),
        NodeConfig {
            slot_offset: (2 * PER_SHARD) as u64,
            ..pipestream_search::harness::stated_embedding(TEST_MODEL, DIM)
        },
    )
    .await;
    send_vectors(&addr2, unit_vectors(PER_SHARD, DIM, 0x0971_0009), DIM, true).await;
    handles.push(h2);
    let mut three_addrs = addrs;
    three_addrs.push(addr2);
    let scaled_out = CoordinatorServiceImpl::new(three_addrs)
        .with_dense_execution_policy(DenseExecutionPolicy::from_document(two_shard_doc).unwrap());
    let scale_out_res = run_auto(&scaled_out, 10).await;
    assert_eq!(scale_out_res.resolved_mode, Mode::Exhaustive as i32);
    assert_eq!(
        scale_out_res.coverage,
        DenseCoverage::ExhaustiveCertified as i32
    );
    assert!(!scale_out_res.policy_qualified);
    assert!(scale_out_res.fallback_reason.contains("corpus_fingerprint"));
    assert_eq!(dense_policy_drifts(&scaled_out), 1);

    relay_handle.abort();
    for h in handles {
        h.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foreign_hardware_drifts_auto_closed_and_mixed_relay_children_clear_host() {
    let local = local_host_profile();
    let foreign_host = DenseHostProfile {
        cpu_model: "foreign-cpu-model".into(),
        simd_features: vec!["sse2".into()],
        logical_cores: 64,
    };
    let local_fp = fleet_fingerprint(std::slice::from_ref(&local));
    assert_ne!(
        local_fp,
        fleet_fingerprint(std::slice::from_ref(&foreign_host))
    );
    assert_ne!(local_fp, fleet_fingerprint(&[local, foreign_host.clone()]));
    assert_ne!(local_fp, fleet_fingerprint(&[DenseHostProfile::default()]));

    let (addrs, handles) = graph_fleet().await;
    let base = CoordinatorServiceImpl::new(addrs.clone());
    let mut foreign_doc =
        SearchService::optimize_dense_policy(&base, Request::new(optimize_request(false)))
            .await
            .unwrap()
            .into_inner()
            .policy
            .unwrap();
    foreign_doc.hosts = vec![foreign_host.clone(), foreign_host];
    foreign_doc.hardware_fingerprint = fleet_fingerprint(&foreign_doc.hosts);
    let foreign = CoordinatorServiceImpl::new(addrs.clone())
        .with_dense_execution_policy(DenseExecutionPolicy::from_document(foreign_doc).unwrap());
    let hw_out = run_auto(&foreign, 10).await;
    assert_eq!(hw_out.resolved_mode, Mode::Exhaustive as i32);
    assert_eq!(hw_out.coverage, DenseCoverage::ExhaustiveCertified as i32);
    assert!(!hw_out.policy_qualified);
    assert!(hw_out.fallback_reason.contains("hardware_fingerprint"));
    assert_eq!(dense_policy_drifts(&foreign), 1);

    let mut c0 = NodeServiceClient::connect(addrs[0].clone()).await.unwrap();
    let r0 = c0
        .get_vector_backend(GetVectorBackendRequest::default())
        .await
        .unwrap()
        .into_inner();
    let mut r1 = r0.clone();
    r1.host.as_mut().unwrap().logical_cores += 4;
    let mixed = merge_vector_backend(&["a".into(), "b".into()], &[r0, r1]).unwrap();
    assert!(mixed.host.is_none());

    for h in handles {
        h.abort();
    }
}
