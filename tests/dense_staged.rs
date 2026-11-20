//! Staged bit-plane selection end to end: an owned embedded TurboVec image
//! large enough for its bit-plane cache advertises `staged_top_k` on a host
//! whose kernels read bit planes, and BALANCED then selects by staged top-k
//! without certifying coverage; a smaller image keeps the disclosed
//! exhaustive fallback, and the streaming route refuses staged selection.

mod common;

use common::{fit_calibration, start_node, unit_vectors};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::seeded_index;
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    search_query, selection_query, DenseCoverage, DenseExecutionMode as Mode, DenseQuery,
    DenseTechnique, QueryRequest, SearchQuery, SelectionQuery,
};
use tonic::Request;

const DIM: usize = 32;

fn host_reads_bit_planes() -> bool {
    #[cfg(target_arch = "aarch64")]
    {
        true
    }
    #[cfg(target_arch = "x86_64")]
    {
        std::arch::is_x86_feature_detected!("avx512vbmi")
            && std::arch::is_x86_feature_detected!("avx512vnni")
    }
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
    {
        false
    }
}

async fn coordinator(rows: usize, stream: bool) -> (CoordinatorServiceImpl, Vec<f32>) {
    let corpus = unit_vectors(rows, DIM, 0x57A6_0001);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus[..1024 * DIM]);
    let mut index = seeded_index(DIM, 4, &shift, &scale);
    index.add(&corpus, DIM).unwrap();
    let (addr, _handle) = start_node(index, NodeConfig::default()).await;
    let coordinator = CoordinatorServiceImpl::new(vec![addr]).with_stream_search(stream);
    (coordinator, unit_vectors(1, DIM, 0x57A6_0002))
}

fn balanced(vector: &[f32], k: u32) -> QueryRequest {
    QueryRequest {
        k,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Search(SearchQuery {
                id: "vec".into(),
                query: Some(search_query::Query::Dense(DenseQuery {
                    vector: vector.to_vec(),
                    execution_mode: Mode::Balanced as i32,
                    ..Default::default()
                })),
            })),
        }),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn balanced_selects_by_staged_top_k_where_the_image_and_host_allow() {
    let (coordinator, vector) = coordinator(40_000, false).await;
    let response = coordinator
        .query(Request::new(balanced(&vector, 10)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.hits.len(), 10);
    let outcome = response.dense_execution.unwrap();
    if host_reads_bit_planes() {
        assert_eq!(outcome.resolved_mode, Mode::Balanced as i32);
        assert_eq!(outcome.preset, "bitplane-balanced-v1");
        assert_eq!(outcome.coverage, DenseCoverage::CandidateSet as i32);
        assert_eq!(
            outcome.techniques[0].technique,
            DenseTechnique::BitplaneStaged as i32
        );
    } else {
        assert_eq!(outcome.resolved_mode, Mode::Exhaustive as i32);
        assert!(!outcome.fallback_reason.is_empty());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_images_and_streaming_coordinators_keep_the_disclosed_fallback() {
    for (rows, stream) in [(2_048, false), (40_000, true)] {
        let (coordinator, vector) = coordinator(rows, stream).await;
        let outcome = coordinator
            .query(Request::new(balanced(&vector, 10)))
            .await
            .unwrap()
            .into_inner()
            .dense_execution
            .unwrap();
        assert_eq!(
            outcome.resolved_mode,
            Mode::Exhaustive as i32,
            "rows={rows} stream={stream}"
        );
        assert_eq!(outcome.coverage, DenseCoverage::ExhaustiveCertified as i32);
        assert!(!outcome.fallback_reason.is_empty());
    }
}

/// A staged point a policy measured qualifies AUTO end to end: the routing
/// the point recorded reaches the shards as part of the staged plan instead
/// of being refused by the direct plan check.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn auto_serves_a_measured_staged_point() {
    use pipestream_search::pb::{
        DenseExecutionPolicyDocument, DenseExecutionShape, DenseFilterStrategy, DensePolicyPoint,
        DenseScorePrecision,
    };
    if !host_reads_bit_planes() {
        return;
    }
    let (coordinator, vector) = coordinator(40_000, false).await;
    let served = coordinator.query(Request::new(balanced(&vector, 10))).await;
    let served = served.unwrap().into_inner().dense_execution.unwrap();
    let point = DensePolicyPoint {
        k: 10,
        filter_selectivity_ppm_min: 1_000_000,
        filter_selectivity_ppm_max: 1_000_000,
        candidates: 10,
        measured_recall_ppm: 990_000,
        mode: Mode::Balanced as i32,
        technique: DenseTechnique::BitplaneStaged as i32,
        selection_precision: DenseScorePrecision::Quantized as i32,
        output_precision: DenseScorePrecision::Quantized as i32,
        filter_strategy: DenseFilterStrategy::Speed as i32,
        shape: DenseExecutionShape::Unary as i32,
        approximate_p50_us: 100,
        approximate_p99_us: 200,
        exhaustive_p50_us: 1_000,
        exhaustive_p99_us: 2_000,
        approximate_qps: 10_000.0,
        exhaustive_qps: 1_000.0,
        ..Default::default()
    };
    let document = DenseExecutionPolicyDocument {
        format_version: pipestream_search::dense_policy::FORMAT_VERSION,
        policy_id: "staged".into(),
        embedding_model: "test".into(),
        provider_backend: served.provider_backend,
        scoring_fingerprint: served.scoring_fingerprint,
        corpus_version: coordinator.dense_corpus_version().await.unwrap(),
        hardware_fingerprint: pipestream_search::dense_policy::host_fingerprint(
            &pipestream_search::dense_policy::local_host_profile(),
        ),
        host: Some(pipestream_search::dense_policy::local_host_profile()),
        corpus_rows: 40_000,
        dimensions: DIM as u32,
        measured_queries: 8,
        target_recall_ppm: 950_000,
        points: vec![point],
        ..Default::default()
    };
    let policy = pipestream_search::dense_policy::DenseExecutionPolicy::from_document(document);
    let auto = coordinator.with_dense_execution_policy(policy.unwrap());
    let mut request = balanced(&vector, 10);
    if let Some(selection_query::Node::Search(leaf)) =
        request.selection.as_mut().unwrap().node.as_mut()
    {
        if let Some(search_query::Query::Dense(dense)) = leaf.query.as_mut() {
            dense.execution_mode = Mode::Auto as i32;
        }
    }
    let outcome = auto
        .query(Request::new(request))
        .await
        .unwrap()
        .into_inner();
    let outcome = outcome.dense_execution.unwrap();
    assert!(outcome.policy_qualified, "{}", outcome.fallback_reason);
    assert_eq!(
        outcome.techniques[0].technique,
        DenseTechnique::BitplaneStaged as i32
    );
}
