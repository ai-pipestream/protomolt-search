//! Staged bit-plane selection end to end: an owned embedded TurboVec image
//! large enough for its bit-plane cache advertises `staged_top_k` on a host
//! whose kernels read bit planes, and BALANCED then selects by staged top-k
//! without certifying coverage; a smaller image keeps the disclosed
//! exhaustive fallback, and the streaming route refuses staged selection.

mod common;

use common::{fit_calibration, start_node, unit_vectors};
use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::coordinator::{dense_policy_drifts, CoordinatorServiceImpl};
use pipestream_search::dense_policy::{DenseExecutionPolicy, LiveIdentity};
use pipestream_search::harness::{fake_ann, seeded_index};
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    search_query, search_shard_request, selection_query, AddDocumentsRequest, AddVectorsRequest,
    CollapseSpec, DenseCoverage, DenseExecutionMode as Mode, DenseExecutionPolicyDocument,
    DenseExecutionShape, DenseFilterStrategy, DensePolicyPoint,
    DensePrecisionRequest as PrecisionRequest, DenseQuery, DenseScorePrecision, DenseTechnique,
    DocLineage, QueryRequest, SearchQuery, SearchRequest, SearchShardRequest, SelectionQuery,
    StartShardSearch,
};
use tonic::Request;

const DIM: usize = 32;

fn host_reads_4bit_planes() -> bool {
    #[cfg(target_arch = "aarch64")]
    {
        std::arch::is_aarch64_feature_detected!("dotprod")
    }
    #[cfg(target_arch = "x86_64")]
    {
        std::arch::is_x86_feature_detected!("avx512vbmi")
            && std::arch::is_x86_feature_detected!("avx512vnni")
            && std::arch::is_x86_feature_detected!("avx512bw")
            && std::arch::is_x86_feature_detected!("avx512f")
    }
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
    {
        false
    }
}

async fn coordinator_shape(
    rows: usize,
    dim: usize,
    bits: usize,
    stream: bool,
) -> (CoordinatorServiceImpl, Vec<f32>) {
    let sample_rows = rows.min(1024);
    let corpus = unit_vectors(rows, dim, 0x57A6_0001);
    let (shift, scale) = fit_calibration(dim, bits, &corpus[..sample_rows * dim]);
    let mut index = seeded_index(dim, bits, &shift, &scale);
    index.add(&corpus, dim).unwrap();
    let (addr, _handle) = start_node(
        index,
        pipestream_search::harness::stated_embedding(pipestream_search::harness::TEST_MODEL, dim),
    )
    .await;
    let coordinator = CoordinatorServiceImpl::new(vec![addr]).with_stream_search(stream);
    (coordinator, unit_vectors(1, dim, 0x57A6_0002))
}

async fn coordinator(rows: usize, stream: bool) -> (CoordinatorServiceImpl, Vec<f32>) {
    coordinator_shape(rows, DIM, 4, stream).await
}

fn balanced(vector: &[f32], k: u32) -> QueryRequest {
    QueryRequest {
        k,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Search(SearchQuery {
                id: "vec".into(),
                query: Some(search_query::Query::Dense(DenseQuery {
                    field: "vector".into(),
                    embedding_model: pipestream_search::harness::TEST_MODEL.into(),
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
    if host_reads_4bit_planes() {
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
async fn three_bit_and_unsupported_geometry_never_advertise_or_report_staged_selection() {
    for (dim, bits) in [(32, 3), (16, 4), (16, 2)] {
        let (coordinator, vector) = coordinator_shape(40_000, dim, bits, false).await;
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
            "dim={dim} bits={bits} must fall back to exhaustive scan"
        );
        assert_eq!(outcome.coverage, DenseCoverage::ExhaustiveCertified as i32);
        assert_ne!(
            outcome.techniques[0].technique,
            DenseTechnique::BitplaneStaged as i32
        );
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

fn auto_query(vector: &[f32], k: u32, precision: PrecisionRequest) -> QueryRequest {
    QueryRequest {
        k,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Search(SearchQuery {
                id: "vec".into(),
                query: Some(search_query::Query::Dense(DenseQuery {
                    field: "vector".into(),
                    embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                    vector: vector.to_vec(),
                    execution_mode: Mode::Auto as i32,
                    precision: precision as i32,
                    ..Default::default()
                })),
            })),
        }),
        ..Default::default()
    }
}

fn staged_policy(
    live: &LiveIdentity,
    k: u32,
    q_depth: u32,
    fp32_depth: u32,
) -> DenseExecutionPolicy {
    let point = |output: DenseScorePrecision, candidates: u32| DensePolicyPoint {
        k,
        filter_selectivity_ppm_min: 1_000_000,
        filter_selectivity_ppm_max: 1_000_000,
        candidates,
        measured_recall_ppm: 995_000,
        mode: Mode::Balanced as i32,
        technique: DenseTechnique::BitplaneStaged as i32,
        selection_precision: DenseScorePrecision::Quantized as i32,
        output_precision: output as i32,
        filter_strategy: DenseFilterStrategy::Default as i32,
        shape: DenseExecutionShape::Unary as i32,
        approximate_p50_us: 10,
        approximate_p99_us: 20,
        exhaustive_p50_us: 100,
        exhaustive_p99_us: 200,
        approximate_qps: 1000.0,
        exhaustive_qps: 100.0,
        ..Default::default()
    };
    let hosts = vec![pipestream_search::dense_policy::local_host_profile()];
    DenseExecutionPolicy::from_document(DenseExecutionPolicyDocument {
        format_version: pipestream_search::dense_policy::FORMAT_VERSION,
        policy_id: "staged-v2".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        provider_backend: live.provider_backend.clone(),
        scoring_fingerprint: live.scoring_fingerprint.clone(),
        corpus_generation: live.corpus_generation,
        corpus_rows: live.corpus_rows,
        deleted_docs: live.deleted_docs,
        corpus_fingerprint: live.corpus_fingerprint.clone(),
        dimensions: live.dimensions,
        measured_queries: pipestream_search::dense_policy::MIN_MEASURED_QUERIES,
        target_recall_ppm: 950_000,
        hardware_fingerprint: pipestream_search::dense_policy::fleet_fingerprint(&hosts),
        node_count: 1,
        hosts,
        points: vec![
            point(DenseScorePrecision::Quantized, q_depth),
            point(DenseScorePrecision::Fp32, fp32_depth),
        ],
        max_speed_ratio_ppm: pipestream_search::dense_policy::MAX_SPEED_RATIO_PPM,
        min_measured_queries: pipestream_search::dense_policy::MIN_MEASURED_QUERIES,
    })
    .unwrap()
}

async fn ingest_vectors(addr: &str, corpus: &[f32]) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let batches: Vec<AddVectorsRequest> = corpus
        .chunks(10_000 * DIM)
        .map(|chunk| AddVectorsRequest {
            materialized_rows: Vec::new(),
            vectors: chunk.to_vec(),
            dim: DIM as u32,
        })
        .collect();
    client
        .add_vectors(tokio_stream::iter(batches))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn auto_qualifies_staged_quantized_and_fp32_points_deterministically() {
    let corpus = unit_vectors(128, DIM, 0x57A6_1001);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let index = fake_ann::fake_staged_index(seeded_index(DIM, 4, &shift, &scale));
    let (addr, _handle) = start_node(
        index,
        pipestream_search::harness::stated_embedding(pipestream_search::harness::TEST_MODEL, DIM),
    )
    .await;
    ingest_vectors(&addr, &corpus).await;

    let base = CoordinatorServiceImpl::new(vec![addr]).with_topology_generation(5);
    let live = base.live_dense_identity().await.unwrap();
    let coordinator = base.with_dense_execution_policy(staged_policy(&live, 10, 24, 32));
    let qvec = unit_vectors(1, DIM, 0x57A6_1002);

    let quantized = coordinator
        .query(Request::new(auto_query(&qvec, 10, PrecisionRequest::Auto)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(quantized.executed, "search");
    let q_out = quantized.dense_execution.unwrap();
    assert_eq!(q_out.resolved_mode, Mode::Balanced as i32);
    assert!(q_out.policy_qualified);
    assert_eq!(q_out.candidate_depth, 24);
    assert_eq!(q_out.filter_strategy, DenseFilterStrategy::Default as i32);
    assert_eq!(q_out.coverage, DenseCoverage::CandidateSet as i32);
    assert_eq!(
        q_out.techniques[0].technique,
        DenseTechnique::BitplaneStaged as i32
    );

    let fp32 = coordinator
        .query(Request::new(auto_query(&qvec, 10, PrecisionRequest::Fp32)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(fp32.executed, "search:fp32_pool");
    let fp_out = fp32.dense_execution.unwrap();
    assert_eq!(fp_out.resolved_mode, Mode::Balanced as i32);
    assert!(fp_out.policy_qualified);
    assert_eq!(fp_out.candidate_depth, 32);
    assert_eq!(
        fp_out.selection_precision,
        DenseScorePrecision::Quantized as i32
    );
    assert_eq!(fp_out.output_precision, DenseScorePrecision::Fp32 as i32);
    assert_eq!(
        fp_out.techniques[0].technique,
        DenseTechnique::BitplaneStaged as i32
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn auto_serves_staged_policy_over_real_embedded_turbovec_40k() {
    let corpus = unit_vectors(40_000, DIM, 0x57A6_2001);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus[..1024 * DIM]);
    let index = seeded_index(DIM, 4, &shift, &scale);
    let (addr, _handle) = start_node(
        index,
        pipestream_search::harness::stated_embedding(pipestream_search::harness::TEST_MODEL, DIM),
    )
    .await;
    ingest_vectors(&addr, &corpus).await;

    let base = CoordinatorServiceImpl::new(vec![addr]).with_topology_generation(9);
    let live = base.live_dense_identity().await.unwrap();
    let coordinator = base.with_dense_execution_policy(staged_policy(&live, 10, 40, 64));
    let qvec = unit_vectors(1, DIM, 0x57A6_2002);

    let mut drifts = 0;
    for (prec, expected_depth) in [
        (PrecisionRequest::Quantized, 40),
        (PrecisionRequest::Fp32, 64),
    ] {
        let outcome = coordinator
            .query(Request::new(auto_query(&qvec, 10, prec)))
            .await
            .unwrap()
            .into_inner()
            .dense_execution
            .unwrap();
        if host_reads_4bit_planes() {
            assert_eq!(outcome.resolved_mode, Mode::Balanced as i32);
            assert!(outcome.policy_qualified);
            assert_eq!(outcome.candidate_depth, expected_depth);
            assert_eq!(
                outcome.techniques[0].technique,
                DenseTechnique::BitplaneStaged as i32
            );
        } else {
            assert_eq!(outcome.resolved_mode, Mode::Exhaustive as i32);
            assert!(!outcome.policy_qualified);
            assert!(outcome
                .fallback_reason
                .contains("staged bit-plane selection"));
            drifts += 1;
        }
        assert_eq!(dense_policy_drifts(&coordinator), drifts);
    }
}

async fn start_parented_staged_node(
    corpus: &[f32],
) -> (
    String,
    NodeServiceClient<tonic::transport::Channel>,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
) {
    let (shift, scale) = fit_calibration(DIM, 4, corpus);
    let index = fake_ann::fake_staged_index(seeded_index(DIM, 4, &shift, &scale));
    let cfg = NodeConfig {
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        ..pipestream_search::harness::stated_embedding(pipestream_search::harness::TEST_MODEL, DIM)
    };
    let (addr, handle) = start_node(index, cfg).await;
    let mut node_client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    let docs = (0..64u64).map(|i| AddDocumentsRequest {
        text: format!("chunk {i} about vector staging"),
        analysis: Some(body_spec()),
        lineage: Some(DocLineage {
            parent_id: i / 4,
            ..Default::default()
        }),
        ..Default::default()
    });
    node_client
        .add_documents(tokio_stream::iter(docs))
        .await
        .unwrap();
    ingest_vectors(&addr, corpus).await;
    (addr, node_client, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn collapse_parents_and_staged_selection_are_rejected_while_query_collapse_serves_staged() {
    let corpus = unit_vectors(64, DIM, 0x57A6_3001);
    let (addr, mut node_client, _handle) = start_parented_staged_node(&corpus).await;
    let qvec = unit_vectors(1, DIM, 0x57A6_3002);
    let coordinator = CoordinatorServiceImpl::new(vec![addr]);

    let search_err = coordinator
        .search(Request::new(SearchRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            k: 4,
            vector: qvec.clone(),
            collapse_parents: true,
            staged_selection: true,
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(search_err.code(), tonic::Code::InvalidArgument);
    assert!(search_err
        .message()
        .contains("collapse_parents and staged_selection are mutually exclusive"));

    let mut shard_stream = node_client
        .search_shard(tokio_stream::iter([SearchShardRequest {
            payload: Some(search_shard_request::Payload::Start(StartShardSearch {
                vector_field: "vector".into(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                k: 4,
                vector: qvec.clone(),
                collapse_parents: true,
                staged_selection: true,
                ..Default::default()
            })),
        }]))
        .await
        .unwrap()
        .into_inner();
    let shard_err = shard_stream.message().await.unwrap_err();
    assert_eq!(shard_err.code(), tonic::Code::InvalidArgument);
    assert!(shard_err
        .message()
        .contains("collapse_parents and staged_selection are mutually exclusive"));

    let mut collapsed_query = balanced(&qvec, 4);
    collapsed_query.collapse = Some(CollapseSpec {
        map_key: None,
        column: "parent_id".into(),
        inner_hits: 1,
    });
    let collapsed = coordinator
        .query(Request::new(collapsed_query))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(collapsed.hits.len(), 4);
    let out = collapsed.dense_execution.unwrap();
    assert_eq!(out.resolved_mode, Mode::Balanced as i32);
    assert_eq!(
        out.techniques[0].technique,
        DenseTechnique::BitplaneStaged as i32
    );
}
