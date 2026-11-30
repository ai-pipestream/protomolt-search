//! End-to-end staged bit-plane (`BitplaneStaged`) `OptimizeDensePolicy` +
//! `Query(AUTO)` verification and non-exhaustive ANN baseline refusal.

use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::dense_policy::DenseExecutionPolicy;
use pipestream_search::harness::{fake_ann, fit_calibration, seeded_index, start_node};
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    DenseExecutionMode as Mode, DenseExecutionPolicyDocument, DenseFilterStrategy,
    DensePrecisionRequest, DenseScorePrecision, DenseTechnique, OptimizeDensePolicyRequest,
};
use tonic::Request;

use super::{auto_query, send_vectors, unit_vectors};

async fn assert_staged_auto_serves(coord: &CoordinatorServiceImpl, dim: usize) {
    for prec in [
        DensePrecisionRequest::Quantized,
        DensePrecisionRequest::Fp32,
    ] {
        let outcome = coord
            .query(Request::new(auto_query(10, dim, prec)))
            .await
            .unwrap()
            .into_inner()
            .dense_execution
            .unwrap();
        assert!(outcome.policy_qualified, "precision={prec:?}: {outcome:?}");
        assert_eq!(outcome.resolved_mode, Mode::Balanced as i32);
        assert_eq!(outcome.filter_strategy, DenseFilterStrategy::Default as i32);
        assert!(
            outcome
                .techniques
                .iter()
                .any(|t| t.technique == DenseTechnique::BitplaneStaged as i32),
            "precision={prec:?} techniques={:?}",
            outcome.techniques
        );
    }
}

/// The measured document with every point's latencies replaced by a fixed
/// pair in which only the staged technique beats the exhaustive scan. The
/// fake staged index is no faster than its own exhaustive scan, and which of
/// two equal scans a host times as quicker is not something a test may rest
/// on.
fn with_staged_faster(mut doc: DenseExecutionPolicyDocument) -> DenseExecutionPolicy {
    for point in &mut doc.points {
        let staged = point.technique == DenseTechnique::BitplaneStaged as i32;
        let (approximate, exhaustive) = if staged { (1, 2) } else { (2, 1) };
        point.approximate_p50_us = approximate;
        point.approximate_p99_us = approximate;
        point.exhaustive_p50_us = exhaustive;
        point.exhaustive_p99_us = exhaustive;
    }
    DenseExecutionPolicy::from_document(doc).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fake_staged_optimize_installs_and_its_points_serve_auto_at_both_precisions() {
    const TV_DIM: usize = 32;
    let corpus = unit_vectors(256, TV_DIM, 0x57A6_2001);
    let (shift, scale) = fit_calibration(TV_DIM, 4, &corpus);
    let index = fake_ann::fake_staged_index(seeded_index(TV_DIM, 4, &shift, &scale));
    let (addr, handle) = start_node(index, NodeConfig::default()).await;
    send_vectors(&addr, corpus, TV_DIM, false).await;

    let dir = std::env::temp_dir().join(format!("dense-opt-fake-staged-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("policy.binpb");
    let coordinator = CoordinatorServiceImpl::new(vec![addr.clone()])
        .with_dense_execution_policy_at(path.clone(), None);
    let req = OptimizeDensePolicyRequest {
        policy_id: "fake-staged-opt".into(),
        embedding_model: "test".into(),
        target_recall_ppm: 500_000,
        k: vec![10],
        query_vectors: unit_vectors(4, TV_DIM, 0x57A6_2002),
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
    assert_eq!(
        DenseExecutionPolicy::load(&path).unwrap().fingerprint(),
        resp.policy_fingerprint
    );
    let serving = CoordinatorServiceImpl::new(vec![addr])
        .with_dense_execution_policy(with_staged_faster(doc));
    assert_staged_auto_serves(&serving, TV_DIM).await;
    let _ = std::fs::remove_dir_all(dir);
    handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ann_without_exhaustive_baseline_refuses_optimize_cleanly() {
    const ANN_DIM: usize = 32;
    let corpus = unit_vectors(256, ANN_DIM, 0x57A6_3001);
    let (shift, scale) = fit_calibration(ANN_DIM, 4, &corpus);
    let index = fake_ann::fake_ann_index(seeded_index(ANN_DIM, 4, &shift, &scale));
    let (addr, handle) = start_node(index, NodeConfig::default()).await;
    send_vectors(&addr, corpus, ANN_DIM, false).await;

    let coordinator = CoordinatorServiceImpl::new(vec![addr]);
    // fake-ann has walks=true, exhaustive_scan=false, enumerates=false; verify
    // that optimize refuses cleanly when no certified exhaustive baseline exists.
    let req = OptimizeDensePolicyRequest {
        policy_id: "fake-ann-opt".into(),
        embedding_model: "test".into(),
        target_recall_ppm: 500_000,
        k: vec![10],
        query_vectors: unit_vectors(2, ANN_DIM, 0x57A6_3002),
        max_runtime_ms: 30_000,
        install: false,
        ..Default::default()
    };
    let err = SearchService::optimize_dense_policy(&coordinator, Request::new(req))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    handle.abort();
}
