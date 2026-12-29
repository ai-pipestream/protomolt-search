//! End-to-end staged bit-plane (`BitplaneStaged`) `OptimizeDensePolicy` +
//! `Query(AUTO)` verification and non-exhaustive ANN baseline refusal.

use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::dense_policy::{DenseExecutionPolicy, RequestKey};
use pipestream_search::harness::{fake_ann, fit_calibration, seeded_index, start_node};
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    DenseExecutionMode as Mode, DenseExecutionShape, DenseFilterStrategy, DensePrecisionRequest,
    DenseScorePrecision, DenseTechnique, DenseUnaryReason, OptimizeDensePolicyRequest,
};
use tonic::Request;

use super::{auto_query, send_vectors, unit_vectors, SAMPLE};
use crate::common::policy::{assert_auto_follows, with_latencies};

const PRECISIONS: [(DensePrecisionRequest, DenseScorePrecision); 2] = [
    (
        DensePrecisionRequest::Quantized,
        DenseScorePrecision::Quantized,
    ),
    (DensePrecisionRequest::Fp32, DenseScorePrecision::Fp32),
];

/// AUTO on `coord` does what `policy` says of its points, which were measured
/// with one answer per shard: it serves a staged one that way, or streams the
/// exhaustive scan and names the verdict on those points.
async fn assert_auto_answers(
    coord: &CoordinatorServiceImpl,
    policy: &DenseExecutionPolicy,
    dim: usize,
) -> Vec<bool> {
    let mut served = Vec::new();
    for (request, output) in PRECISIONS {
        let outcome = coord
            .query(Request::new(auto_query(10, dim, request)))
            .await
            .unwrap()
            .into_inner()
            .dense_execution
            .unwrap();
        let key = RequestKey {
            k: 10,
            candidate_depth: 0,
            filter_selectivity_ppm: 1_000_000,
            output_precision: output,
            shape: DenseExecutionShape::Unary,
        };
        assert_auto_follows(policy, key, &outcome);
        let (shape, reason) = if outcome.policy_qualified {
            (
                DenseExecutionShape::Unary,
                DenseUnaryReason::UnaryPolicyPoint,
            )
        } else {
            (
                DenseExecutionShape::Streaming,
                DenseUnaryReason::Unspecified,
            )
        };
        assert_eq!((outcome.shape(), outcome.unary_reason()), (shape, reason));
        let staged = DenseTechnique::BitplaneStaged as i32;
        let ran_staged = outcome.techniques.iter().any(|t| t.technique == staged);
        assert_eq!(ran_staged, outcome.policy_qualified, "{outcome:?}");
        served.push(outcome.policy_qualified);
    }
    served
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fake_staged_optimize_installs_and_its_points_serve_auto_at_both_precisions() {
    const TV_DIM: usize = 32;
    let corpus = unit_vectors(256, TV_DIM, 0x57A6_2001);
    let (shift, scale) = fit_calibration(TV_DIM, 4, &corpus);
    let index = fake_ann::fake_staged_index(seeded_index(TV_DIM, 4, &shift, &scale));
    let (addr, handle) = start_node(
        index,
        pipestream_search::harness::stated_embedding(
            pipestream_search::harness::TEST_MODEL,
            TV_DIM,
        ),
    )
    .await;
    send_vectors(&addr, corpus, TV_DIM, false).await;

    let dir = std::env::temp_dir().join(format!("dense-opt-fake-staged-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("policy.binpb");
    let coordinator = CoordinatorServiceImpl::new(vec![addr.clone()])
        .with_dense_execution_policy_at(path.clone(), None);
    let req = OptimizeDensePolicyRequest {
        field: "vector".into(),
        policy_id: "fake-staged-opt".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        target_recall_ppm: 500_000,
        k: vec![10],
        query_vectors: unit_vectors(SAMPLE, TV_DIM, 0x57A6_2002),
        max_runtime_ms: 120_000,
        install: true,
        ..Default::default()
    };
    let resp = SearchService::optimize_dense_policy(&coordinator, Request::new(req))
        .await
        .unwrap()
        .into_inner();
    assert!(resp.installed);
    let doc = resp.policy.unwrap();
    for out_prec in [DenseScorePrecision::Quantized, DenseScorePrecision::Fp32] {
        assert!(doc.points.iter().any(|p| {
            p.output_precision == out_prec as i32
                && p.technique == DenseTechnique::BitplaneStaged as i32
                && p.filter_strategy == DenseFilterStrategy::Default as i32
                && p.measured_recall_ppm >= 500_000
        }));
    }
    let installed = DenseExecutionPolicy::load(&path).unwrap();
    assert_eq!(installed.fingerprint(), resp.policy_fingerprint);
    assert_eq!(installed.policy_id(), "fake-staged-opt");
    // Whether a point serves here is the measured latencies' call. The fixed
    // ones below have it both ways.
    assert_auto_answers(&coordinator, &installed, TV_DIM).await;
    for staged_wins in [true, false] {
        let policy = with_latencies(doc.clone(), staged_wins);
        let serving = CoordinatorServiceImpl::new(vec![addr.clone()])
            .with_dense_execution_policy(policy.clone());
        let served = assert_auto_answers(&serving, &policy, TV_DIM).await;
        assert_eq!(served, [staged_wins; 2]);
    }
    let _ = std::fs::remove_dir_all(dir);
    handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ann_without_exhaustive_baseline_refuses_optimize_cleanly() {
    const ANN_DIM: usize = 32;
    let corpus = unit_vectors(256, ANN_DIM, 0x57A6_3001);
    let (shift, scale) = fit_calibration(ANN_DIM, 4, &corpus);
    let index = fake_ann::fake_ann_index(seeded_index(ANN_DIM, 4, &shift, &scale));
    let (addr, handle) = start_node(
        index,
        pipestream_search::harness::stated_embedding(
            pipestream_search::harness::TEST_MODEL,
            ANN_DIM,
        ),
    )
    .await;
    send_vectors(&addr, corpus, ANN_DIM, false).await;

    let coordinator = CoordinatorServiceImpl::new(vec![addr]);
    // fake-ann has walks=true, exhaustive_scan=false, enumerates=false; verify
    // that optimize refuses cleanly when no certified exhaustive baseline exists.
    let req = OptimizeDensePolicyRequest {
        field: "vector".into(),
        policy_id: "fake-ann-opt".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        target_recall_ppm: 500_000,
        k: vec![10],
        query_vectors: unit_vectors(SAMPLE, ANN_DIM, 0x57A6_3002),
        max_runtime_ms: 30_000,
        install: false,
        ..Default::default()
    };
    let err = SearchService::optimize_dense_policy(&coordinator, Request::new(req))
        .await
        .unwrap_err();
    // The fleet did not change, so its refusal keeps its code: a retry
    // would meet it again.
    assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err}");
    assert!(err.message().contains("warm-up at k=10"), "{err}");
    assert!(!err.message().contains("during sweep"), "{err}");
    handle.abort();
}
