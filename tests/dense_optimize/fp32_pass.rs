//! A sweep measures the passes its fleet's capabilities named, every `k` of
//! each, or fails: a refusal mid-sweep, or capabilities that moved under the
//! sweep, never install what it had, and a fleet that changed fails ABORTED.

use std::path::PathBuf;

use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::{fake_ann, fit_calibration, seeded_index};
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::OptimizeDensePolicyRequest;
use tokio::sync::oneshot;
use tonic::{Code, Request, Status};

use super::rig::{parked, start_shard_with, ControlledShard};
use super::{unit_vectors, SAMPLE};

const TV_DIM: usize = 32;

/// The native pass's searches at `k = 10` on the staged shard: its warm-up,
/// its truth run and the staged technique at depths 10, 20, 40 and 80, one
/// search per sample query each.
const NATIVE_SEARCHES: usize = 1 + 5 * SAMPLE;

/// The pooled FP32 pass's rescores at `k = 10`: only its staged cells
/// rescore, one call per sample query at each of the four depths.
const FP32_RESCORES: usize = 4 * SAMPLE;

/// The capability that certifies an exhaustive scan, and with it FP32
/// sidecar support.
const EXHAUSTIVE: &str = "exhaustive_completion";

/// A refusal the sweep met because the fleet changed under it: ABORTED, with
/// the recheck's finding and the step the refusal stopped.
fn assert_changed_under_the_sweep(err: &Status, step: &str) {
    assert_eq!(err.code(), Code::Aborted, "{err}");
    assert!(
        err.message()
            .contains("shard capabilities changed during sweep"),
        "{err}"
    );
    assert!(err.message().contains(step), "{err}");
}

struct Rig {
    shard: ControlledShard,
    coordinator: CoordinatorServiceImpl,
    dir: PathBuf,
    path: PathBuf,
}

async fn staged_rig(seed: u64) -> Rig {
    let corpus = unit_vectors(256, TV_DIM, seed);
    let (shift, scale) = fit_calibration(TV_DIM, 4, &corpus);
    let index = fake_ann::fake_staged_index(seeded_index(TV_DIM, 4, &shift, &scale));
    let shard = start_shard_with(index, corpus, TV_DIM, false).await;
    let dir = std::env::temp_dir().join(format!("dense-opt-fp32-{seed:x}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("policy.binpb");
    let coordinator = CoordinatorServiceImpl::new(vec![shard.addr.clone()])
        .with_dense_execution_policy_at(path.clone(), None);
    Rig {
        shard,
        coordinator,
        dir,
        path,
    }
}

/// Run an installing sweep over `ks`, stop the shard advertising
/// `capability` while the armed call is parked and its query has asked what the
/// shard serves, and return the sweep's error.
async fn withdraw_while_parked(
    rig: &Rig,
    ks: Vec<u32>,
    capability: &'static str,
    (entered, release): (oneshot::Receiver<()>, oneshot::Sender<()>),
) -> Status {
    let coordinator = rig.coordinator.clone();
    let req = OptimizeDensePolicyRequest {
        field: "vector".into(),
        policy_id: "fp32-pass".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        target_recall_ppm: 500_000,
        k: ks,
        query_vectors: unit_vectors(SAMPLE, TV_DIM, 0x57A6_4002),
        max_runtime_ms: 120_000,
        install: true,
        ..Default::default()
    };
    let mut sweep = tokio::spawn(async move {
        SearchService::optimize_dense_policy(&coordinator, Request::new(req)).await
    });
    parked(entered, &mut sweep).await;
    rig.shard.every_search_has_asked().await;
    *rig.shard.withdrawn.lock().unwrap() = Some(capability);
    let _ = release.send(());
    let err = sweep
        .await
        .unwrap()
        .expect_err("a fleet that changed under the sweep must fail it");
    assert!(!rig.path.exists(), "a failed sweep must never install");
    let _ = std::fs::remove_dir_all(&rig.dir);
    rig.shard.handle.abort();
    err
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_fp32_truth_run_refused_after_the_warm_up_fails_the_sweep() {
    let rig = staged_rig(0x57A6_4001).await;
    // k = 10, then k = 100. While the FP32 pass's last rescore at k = 10 is
    // parked the shard stops advertising exhaustive completion, so the next
    // query, the FP32 truth run at k = 100, is refused.
    let gate = rig.shard.rescore_gate.arm(FP32_RESCORES);
    let err = withdraw_while_parked(&rig, vec![10, 100], EXHAUSTIVE, gate).await;
    assert_changed_under_the_sweep(
        &err,
        "DENSE_SCORE_PRECISION_FP32 exhaustive truth run at k=100",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_fp32_warm_up_refused_after_the_native_pass_fails_the_sweep() {
    let rig = staged_rig(0x57A6_4003).await;
    // The fleet reported FP32 sidecar support, so the pooled pass runs; its
    // warm-up refused once that support is gone fails the sweep and never
    // leaves it with the native points alone.
    let gate = rig.shard.search_gate.arm(NATIVE_SEARCHES);
    let err = withdraw_while_parked(&rig, vec![10], EXHAUSTIVE, gate).await;
    assert_changed_under_the_sweep(&err, "DENSE_SCORE_PRECISION_FP32 warm-up at k=10");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cell_refused_after_its_technique_is_withdrawn_names_the_cell() {
    let rig = staged_rig(0x57A6_4005).await;
    // The warm-up, the truth run, then the staged cell at depth 10: park its
    // last search and withdraw staged selection, so the depth 20 cell falls
    // back and its receipt is refused.
    let gate = rig.shard.search_gate.arm(1 + 2 * SAMPLE);
    let err = withdraw_while_parked(&rig, vec![10], "staged_top_k", gate).await;
    assert_changed_under_the_sweep(
        &err,
        "DENSE_SCORE_PRECISION_QUANTIZED DENSE_EXECUTION_MODE_BALANCED \
         DENSE_TECHNIQUE_BITPLANE_STAGED cell at k=10, depth 20",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn capabilities_withdrawn_after_the_last_query_abort_the_sweep() {
    let rig = staged_rig(0x57A6_4004).await;
    let gate = rig.shard.rescore_gate.arm(FP32_RESCORES);
    let err = withdraw_while_parked(&rig, vec![10], EXHAUSTIVE, gate).await;
    assert_eq!(err.code(), Code::Aborted, "{err}");
    assert!(
        err.message()
            .contains("shard capabilities changed during sweep"),
        "{err}"
    );
}
