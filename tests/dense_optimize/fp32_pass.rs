//! A precision pass whose warm-up was served measures every `k` or fails the
//! sweep: a refusal at a later `k` never ends the pass with what it had.

use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::{fake_ann, fit_calibration, seeded_index};
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::OptimizeDensePolicyRequest;
use tonic::{Code, Request};

use super::rig::{parked, start_shard_with};
use super::{unit_vectors, SAMPLE};

const TV_DIM: usize = 32;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_fp32_truth_run_refused_after_the_warm_up_fails_the_sweep() {
    let corpus = unit_vectors(256, TV_DIM, 0x57A6_4001);
    let (shift, scale) = fit_calibration(TV_DIM, 4, &corpus);
    let index = fake_ann::fake_staged_index(seeded_index(TV_DIM, 4, &shift, &scale));
    let shard = start_shard_with(index, corpus, TV_DIM, false).await;
    let dir = std::env::temp_dir().join(format!("dense-opt-fp32-pass-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("policy.binpb");
    let coordinator = CoordinatorServiceImpl::new(vec![shard.addr.clone()])
        .with_dense_execution_policy_at(path.clone(), None);

    // k = 10, then k = 100. Only the FP32 pass's staged cells rescore, one
    // ExactVectorRescore call per sample query, and at k = 10 they run at
    // depths 10, 20, 40 and 80. While the last of those calls is parked the
    // shard stops advertising exhaustive completion, so the next query, the
    // FP32 truth run at k = 100, is refused FAILED_PRECONDITION.
    let (entered, release) = shard.rescore_gate.arm(4 * SAMPLE);
    let c1 = coordinator.clone();
    let req = OptimizeDensePolicyRequest {
        policy_id: "fp32-pass".into(),
        embedding_model: "test".into(),
        target_recall_ppm: 500_000,
        k: vec![10, 100],
        query_vectors: unit_vectors(SAMPLE, TV_DIM, 0x57A6_4002),
        max_runtime_ms: 120_000,
        install: true,
        ..Default::default()
    };
    let mut sweep =
        tokio::spawn(
            async move { SearchService::optimize_dense_policy(&c1, Request::new(req)).await },
        );
    parked(entered, &mut sweep).await;
    *shard.withdrawn.lock().unwrap() = Some("exhaustive_completion");
    let _ = release.send(());

    let err = sweep
        .await
        .unwrap()
        .expect_err("a pass refused at k = 100 must not install its k = 10 points alone");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
    assert!(
        err.message()
            .contains("DENSE_SCORE_PRECISION_FP32 truth run at k=100"),
        "{err}"
    );
    assert!(
        !path.exists(),
        "a sweep that stopped early must never install"
    );
    let _ = std::fs::remove_dir_all(dir);
    shard.handle.abort();
}
