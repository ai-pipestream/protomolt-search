//! A request no measured point can describe: a named candidate depth after
//! the policy stopped qualifying. AUTO answers it exhaustively and says why.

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

    // No point measured the named depth. That is no drift.
    let unmeasured = bound(&live, 10);
    let other_depth = auto_at(&unmeasured, &qvec, 24).await;
    assert_exhaustive_because(&other_depth, "measured no point");
    assert_eq!(dense_policy_drifts(&unmeasured), 0);

    // The corpus moved on under a policy that did measure it.
    let mut stale = live.clone();
    stale.corpus_generation += 1;
    let moved_on = bound(&stale, 24);
    let drifted = auto_at(&moved_on, &qvec, 24).await;
    assert_exhaustive_because(&drifted, "corpus_generation");
    assert_eq!(dense_policy_drifts(&moved_on), 1);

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

/// With points measured for both shapes and none fast enough, the receipt of
/// a streamed scan gives the verdict on the `STREAMING` ones. It gives the
/// one on the `UNARY` points only when nothing else was measured.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_receipt_names_the_shape_that_ran_when_both_were_measured_too_slow() {
    let fleet = start_hnsw_fleet(2, 64, 0x4A5E_9203, false).await;
    let live = fleet.coordinator.live_dense_identity().await.unwrap();
    let qvec = unit_vectors(1, DIM, 0x4A5E_9204);
    let measured = |shapes: &[DenseExecutionShape]| {
        let mut document = graph_policy(&live, 5, 24, None).document().clone();
        let points = &mut document.points;
        points.retain(|point| shapes.contains(&point.shape()));
        for point in points {
            point.approximate_p50_us = point.exhaustive_p50_us;
            point.approximate_p99_us = point.exhaustive_p99_us;
        }
        DenseExecutionPolicy::from_document(document).unwrap()
    };
    let (unary, streaming) = (DenseExecutionShape::Unary, DenseExecutionShape::Streaming);
    for (shapes, told) in [
        (&[unary, streaming][..], streaming),
        (&[streaming], streaming),
        (&[unary], unary),
    ] {
        let coordinator = (fleet.coordinator.clone())
            .with_stream_search(true)
            .with_dense_execution_policy(measured(shapes));
        let answer = auto_at(&coordinator, &qvec, 24).await;
        assert_exhaustive_because(&answer, told.as_str_name());
        let ran = answer.dense_execution.unwrap().shape();
        assert_eq!(ran, streaming, "{shapes:?}");
    }
}
