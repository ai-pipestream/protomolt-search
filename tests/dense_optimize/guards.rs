//! Runtime bounds, the sample floor, truncated-sweep refusal, single-flight
//! locking, corpus mutation aborts, and post-sweep host-profile verification
//! ordered via `oneshot` barriers and paused Tokio clocks.

use std::sync::atomic::Ordering;
use std::time::Duration;

use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::dense_policy::local_host_profile;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{DenseExecutionMode as Mode, DensePrecisionRequest};
use tonic::{Code, Request};

use super::rig::{parked, start_controlled_shard};
use super::{auto_query, optimize_request, send_vectors, unit_vectors, DIM, SAMPLE};

#[tokio::test]
async fn max_runtime_ms_stops_waiting_on_a_parked_search_and_a_truncated_sweep_never_installs() {
    let shard = start_controlled_shard(0x0971_0041).await;
    let dir = std::env::temp_dir().join(format!("dense-opt-trunc-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("policy.binpb");
    let coordinator = CoordinatorServiceImpl::new(vec![shard.addr.clone()])
        .with_dense_execution_policy_at(path.clone(), None);

    // The clock is paused over real loopback gRPC. That holds because the
    // shard search runs under `spawn_blocking`, which keeps tokio from
    // auto-advancing a paused clock; a fixture that waited on its own thread
    // or channel would let the clock jump straight to the deadline.
    tokio::time::pause();

    // At k=[10], one search per sample query: call 1 is the warm-up, then
    // the truth run, cell 1 (depth 10 BALANCED) and cell 2 (depth 10 FAST)
    // take SAMPLE calls each. Park on cell 2's first call so exactly 1 cell
    // has finished when max_runtime_ms expires with install=true.
    let (entered_after_one, _release_after_one) = shard.search_gate.arm(2 + 2 * SAMPLE);
    let c1 = coordinator.clone();
    let mut partial = optimize_request(true);
    partial.k = vec![10];
    partial.query_vectors = unit_vectors(SAMPLE, DIM, 0x0971_0043);
    partial.max_runtime_ms = 5_000;
    let mut one_cell = tokio::spawn(async move {
        SearchService::optimize_dense_policy(&c1, Request::new(partial)).await
    });
    parked(entered_after_one, &mut one_cell).await;
    tokio::time::advance(Duration::from_millis(4_800)).await;
    let err = one_cell
        .await
        .unwrap()
        .expect_err("truncated sweep must never return Ok or install partial policy");
    assert_eq!(err.code(), Code::DeadlineExceeded, "{err}");
    assert!(
        err.message().contains("cells finished: 1,"),
        "error must name finished cell count: {err}"
    );
    assert!(
        !path.exists(),
        "truncated sweep with install=true must never write policy file"
    );

    let (entered_zero, _release_zero) = shard.search_gate.arm(1);
    let c0 = coordinator.clone();
    let mut short = optimize_request(false);
    short.max_runtime_ms = 60;
    let mut zero_cell = tokio::spawn(async move {
        SearchService::optimize_dense_policy(&c0, Request::new(short)).await
    });
    parked(entered_zero, &mut zero_cell).await;
    tokio::time::advance(Duration::from_millis(70)).await;
    let err = zero_cell.await.unwrap().unwrap_err();
    assert_eq!(err.code(), Code::DeadlineExceeded);
    assert!(err.message().contains("cells finished: 0,"), "{err}");

    tokio::time::resume();
    let auto = coordinator
        .query(Request::new(auto_query(
            10,
            DIM,
            DensePrecisionRequest::Auto,
        )))
        .await
        .unwrap()
        .into_inner()
        .dense_execution
        .unwrap();
    assert!(!auto.policy_qualified);
    assert_eq!(auto.resolved_mode, Mode::Exhaustive as i32);

    let _ = std::fs::remove_dir_all(dir);
    shard.handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_flight_and_mid_sweep_corpus_mutation_abort_without_installing() {
    let shard = start_controlled_shard(0x0971_0042).await;
    let dir = std::env::temp_dir().join(format!("dense-opt-abort-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("policy.binpb");
    let coordinator = CoordinatorServiceImpl::new(vec![shard.addr.clone()])
        .with_dense_execution_policy_at(path.clone(), None);

    // A named k that cannot be measured refuses the call; the k that fits
    // beside it is not measured alone.
    let mut bad_k = optimize_request(false);
    bad_k.k = vec![10, 99_999];
    let err = SearchService::optimize_dense_policy(&coordinator, Request::new(bad_k))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("requested k 99999"), "{err}");

    let (entered, release) = shard.term_gate.arm(3);
    let c1 = coordinator.clone();
    let mut slow_req = optimize_request(true);
    slow_req.k = vec![10];
    slow_req.query_vectors = unit_vectors(SAMPLE, DIM, 0x0971_0055);
    let slow_clone = slow_req.clone();
    let mut first = tokio::spawn(async move {
        SearchService::optimize_dense_policy(&c1, Request::new(slow_clone)).await
    });
    parked(entered, &mut first).await;

    let second = SearchService::optimize_dense_policy(&coordinator, Request::new(slow_req))
        .await
        .unwrap_err();
    assert_eq!(second.code(), Code::Aborted);

    send_vectors(&shard.addr, unit_vectors(1, DIM, 0x0971_0077), DIM, true).await;
    let _ = release.send(());

    let mutated_err = first.await.unwrap().unwrap_err();
    assert_eq!(mutated_err.code(), Code::Aborted, "{mutated_err:?}");
    assert!(mutated_err
        .message()
        .contains("corpus mutated during sweep"));
    assert!(!path.exists(), "aborted sweep must never install policy");
    let _ = std::fs::remove_dir_all(dir);
    shard.handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mid_sweep_host_profile_drift_aborts_and_sweep_errors_are_not_masked() {
    let shard = start_controlled_shard(0x0971_0099).await;
    let dir = std::env::temp_dir().join(format!("dense-opt-host-drift-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("policy.binpb");
    let coordinator = CoordinatorServiceImpl::new(vec![shard.addr.clone()])
        .with_dense_execution_policy_at(path.clone(), None);
    let pre_identity = coordinator.live_dense_identity().await.unwrap();

    let (entered, release) = shard.search_gate.arm(2);
    let c1 = coordinator.clone();
    let mut req = optimize_request(true);
    req.k = vec![10];
    req.query_vectors = unit_vectors(SAMPLE, DIM, 0x0971_00AA);
    let mut in_flight =
        tokio::spawn(
            async move { SearchService::optimize_dense_policy(&c1, Request::new(req)).await },
        );
    parked(entered, &mut in_flight).await;
    let mut drifted_host = local_host_profile();
    drifted_host.logical_cores += 8;
    *shard.host_override.lock().unwrap() = Some(drifted_host);
    let _ = release.send(());

    let err = in_flight.await.unwrap().unwrap_err();
    assert_eq!(err.code(), Code::Aborted);
    assert!(err.message().contains("host profile"), "{err}");
    assert_eq!(
        coordinator.live_dense_identity().await.unwrap(),
        pre_identity,
        "LiveIdentity stayed unchanged so only explicit host recheck caught drift"
    );
    assert!(!path.exists(), "host drift must discard sweep evidence");

    *shard.host_override.lock().unwrap() = None;
    shard.fail_search.store(true, Ordering::SeqCst);
    let mut fail_req = optimize_request(false);
    fail_req.k = vec![10];
    fail_req.query_vectors = unit_vectors(SAMPLE, DIM, 0x0971_00BB);
    let err = SearchService::optimize_dense_policy(&coordinator, Request::new(fail_req))
        .await
        .unwrap_err();
    // The shard's own code and message, not a post-sweep ABORTED over them.
    assert_eq!(err.code(), Code::Unavailable, "{err}");
    assert!(
        err.message().contains("injected shard search failure"),
        "{err}"
    );
    let _ = std::fs::remove_dir_all(dir);
    shard.handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hedge_delay_discards_a_sweep_under_way_and_refuses_the_next_before_it_searches() {
    let shard = start_controlled_shard(0x0971_00C1).await;
    let dir = std::env::temp_dir().join(format!("dense-opt-hedge-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("policy.binpb");
    // A replica without a hedge delay only takes over when its primary
    // fails, so the sweep starts.
    let coordinator = CoordinatorServiceImpl::new(vec![shard.addr.clone()])
        .with_replicas(vec![Some(shard.addr.clone())])
        .with_dense_execution_policy_at(path.clone(), None);

    let (entered, release) = shard.search_gate.arm(2);
    let c1 = coordinator.clone();
    let mut req = optimize_request(true);
    req.k = vec![10];
    req.query_vectors = unit_vectors(SAMPLE, DIM, 0x0971_00C2);
    let mut in_flight =
        tokio::spawn(
            async move { SearchService::optimize_dense_policy(&c1, Request::new(req)).await },
        );
    parked(entered, &mut in_flight).await;
    coordinator.knobs().set("hedge_delay_ms", "50").unwrap();
    let _ = release.send(());

    // ABORTED, not the FAILED_PRECONDITION of the refusal below: the fleet
    // changed under a sweep that had started.
    let err = in_flight.await.unwrap().unwrap_err();
    assert_eq!(err.code(), Code::Aborted, "{err}");
    assert!(err.message().contains("hedges to replicas"), "{err}");
    assert!(!path.exists(), "a hedged sweep must never install");
    // The parked search was the sweep's second; no third one ran hedged.
    let searches = shard.search_gate.calls.load(Ordering::SeqCst);
    assert_eq!(searches, 2);

    let mut next = optimize_request(false);
    next.k = vec![10];
    let err = SearchService::optimize_dense_policy(&coordinator, Request::new(next))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
    assert!(err.message().contains("hedges to replicas"), "{err}");
    assert_eq!(shard.search_gate.calls.load(Ordering::SeqCst), searches);
    let _ = std::fs::remove_dir_all(dir);
    shard.handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn too_few_sample_queries_are_refused_before_any_search() {
    let shard = start_controlled_shard(0x0971_00D1).await;
    let coordinator = CoordinatorServiceImpl::new(vec![shard.addr.clone()]);
    let mut empty = optimize_request(false);
    empty.query_vectors.clear();
    let err = SearchService::optimize_dense_policy(&coordinator, Request::new(empty))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
    assert!(
        err.message()
            .contains(&format!("fewer than the {SAMPLE} sample queries")),
        "{err}"
    );

    let mut short = optimize_request(false);
    short.query_vectors = unit_vectors(SAMPLE - 1, DIM, 0x0971_00D2);
    let err = SearchService::optimize_dense_policy(&coordinator, Request::new(short))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
    let floor = format!(
        "{} sample queries; a sweep measures at least {SAMPLE}",
        SAMPLE - 1
    );
    assert!(err.message().contains(&floor), "{err}");
    assert_eq!(shard.search_gate.calls.load(Ordering::SeqCst), 0);
    shard.handle.abort();
}
