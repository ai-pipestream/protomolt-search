//! Requests no measured point can describe: a stream a finish window ends
//! on a timer, and a named candidate depth after the policy stopped
//! qualifying. AUTO answers both exhaustively and says why.

use std::time::Duration;

use super::*;

async fn auto_at(
    coordinator: &CoordinatorServiceImpl,
    vector: &[f32],
    selection_k: u32,
) -> QueryResponse {
    let mut request = dense_request(vector, 5, DenseExecutionMode::Auto);
    request.selection_k = selection_k;
    run_query(coordinator, request).await
}

fn assert_exhaustive_because(response: &QueryResponse, reason: &str) {
    assert_eq!(response.hits.len(), 5);
    let outcome = response.dense_execution.as_ref().unwrap();
    assert_eq!(outcome.resolved_mode, DenseExecutionMode::Exhaustive as i32);
    assert_eq!(outcome.coverage, DenseCoverage::ExhaustiveCertified as i32);
    assert!(!outcome.policy_qualified);
    assert!(outcome.policy_point.is_none());
    assert!(
        outcome.fallback_reason.contains(reason),
        "{}",
        outcome.fallback_reason
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_finish_window_in_force_keeps_auto_off_measured_points() {
    let fleet = start_hnsw_fleet(2, 64, 0x4A5E_9101, false).await;
    let live = fleet.coordinator.live_dense_identity().await.unwrap();
    let qvec = unit_vectors(1, DIM, 0x4A5E_9102);
    let with_policy = |stream: bool| {
        fleet
            .coordinator
            .clone()
            .with_stream_search(stream)
            .with_dense_execution_policy(graph_policy(&live, 5, 24, None))
    };
    // Windows far longer than the query: they are in force, never reached.
    let window = Some(Duration::from_secs(30));

    let open = auto_at(&with_policy(true), &qvec, 0).await;
    assert!(open.dense_execution.unwrap().policy_qualified);
    for coordinator in [
        with_policy(true).with_stream_finish_settle(window),
        with_policy(true).with_stream_finish_deadline(window),
    ] {
        assert_exhaustive_because(&auto_at(&coordinator, &qvec, 0).await, "finish window");
    }
    // A unary request never runs under the stream's windows.
    let unary = with_policy(false)
        .with_stream_finish_settle(window)
        .with_stream_finish_deadline(window);
    let outcome = auto_at(&unary, &qvec, 0).await.dense_execution.unwrap();
    assert!(outcome.policy_qualified, "{}", outcome.fallback_reason);
    assert_eq!(outcome.candidate_depth, 24);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_named_depth_falls_back_exhaustively_when_no_point_serves_it() {
    let fleet = start_hnsw_fleet(2, 64, 0x4A5E_9201, false).await;
    let live = fleet.coordinator.live_dense_identity().await.unwrap();
    let qvec = unit_vectors(1, DIM, 0x4A5E_9202);
    let bound = |identity: &LiveIdentity, depth: u32| {
        fleet
            .coordinator
            .clone()
            .with_dense_execution_policy(graph_policy(identity, 5, depth, None))
    };

    let qualified = auto_at(&bound(&live, 24), &qvec, 24).await;
    let outcome = qualified.dense_execution.unwrap();
    assert!(outcome.policy_qualified, "{}", outcome.fallback_reason);
    assert_eq!(outcome.candidate_depth, 24);

    // No point measured the named depth.
    let other_depth = auto_at(&bound(&live, 10), &qvec, 24).await;
    assert_exhaustive_because(&other_depth, "measured no point");

    // The corpus moved on under a policy that did measure it.
    let mut stale = live.clone();
    stale.corpus_generation += 1;
    let before = dense_policy_drift_total();
    let drifted = auto_at(&bound(&stale, 24), &qvec, 24).await;
    assert_exhaustive_because(&drifted, "corpus_generation");
    assert!(dense_policy_drift_total() > before);

    // A depth nothing can use is still refused: on a mode the caller fixed,
    // and on AUTO without a policy to select a point from.
    let mut balanced = dense_request(&qvec, 5, DenseExecutionMode::Balanced);
    balanced.selection_k = 24;
    let mut no_policy = dense_request(&qvec, 5, DenseExecutionMode::Auto);
    no_policy.selection_k = 24;
    for (coordinator, request) in [
        (bound(&live, 24), balanced),
        (fleet.coordinator.clone(), no_policy),
    ] {
        let refused = coordinator.query(Request::new(request)).await.unwrap_err();
        assert!(refused.message().contains("silent no-op"), "{refused}");
    }
}
