//! A shard that fails one call of a query: lost in the BM25 scoring round,
//! in the hybrid call, to the shard timeout, to a call that breaks in
//! transit, or to an error no request can accept an answer without.

use super::*;
use common::in_process_node::after;
use pipestream_search::pb::{QueryIssue, QueryIssueReason, QueryStage, QueryStatus};

fn lost(
    fleet: &FaultyFleet,
    reason: QueryIssueReason,
    stage: QueryStage,
    detail: &str,
) -> QueryIssue {
    QueryIssue {
        reason: reason as i32,
        stage: stage as i32,
        shard: Some(1),
        target: fleet.primary.clone(),
        detail: detail.into(),
        rows_retained: 0,
    }
}

fn of_shard_0(rows: Vec<(u64, u32)>) -> Vec<(u64, u32)> {
    rows.into_iter()
        .filter(|(id, _)| *id < SHARD_DOCS as u64)
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_lost_in_the_scoring_round_leaves_the_fleets_statistics_in_force() {
    let fleet = FaultyFleet::start().await;
    // "0" is in one document of shard 0 and none of shard 1: its weight
    // tells the statistics of the fleet from those of shard 0 alone.
    let request = |allow_partial_results| QueryRequest {
        k: 8,
        selection: Some(lexical_leaf("lex", "0")),
        allow_partial_results,
        ..Default::default()
    };
    let alone = fleet.coordinator_of(&[&fleet.shard_0]);
    let shard_0_alone = query(&alone, request(None)).await.unwrap();
    for (streamed, scoring_rpc) in [(false, "Bm25Query"), (true, "Bm25QueryStream")] {
        let coordinator = fleet.coordinator().with_bm25_stream(streamed);
        let whole = query(&coordinator, request(None)).await.unwrap();
        assert_eq!(whole.status, QueryStatus::Success as i32, "{scoring_rpc}");
        assert_eq!(whole.hits.len(), 1, "{scoring_rpc}");
        assert_eq!(whole.hits[0].doc_id, 0, "{scoring_rpc}");
        assert_ne!(rows(&whole), rows(&shard_0_alone), "{scoring_rpc}");

        fleet.faults.refuse(scoring_rpc, tonic::Code::Unavailable);
        let partial = query(&coordinator, request(None)).await.unwrap();
        assert_eq!(partial.status, QueryStatus::Warn as i32, "{scoring_rpc}");
        assert_eq!(rows(&partial), rows(&whole), "{scoring_rpc}: same weight");
        assert_eq!(partial.coverage, coverage(2, 1, 1), "{scoring_rpc}");
        let detail = format!("{scoring_rpc} refused by the test");
        assert_eq!(
            partial.issues,
            vec![lost(
                &fleet,
                QueryIssueReason::ShardUnavailable,
                QueryStage::Lexical,
                &detail
            )],
            "{scoring_rpc}"
        );
        let error = query(&coordinator, request(Some(false)))
            .await
            .expect_err("no partial answer was accepted");
        assert_eq!(error.code(), tonic::Code::Unavailable, "{scoring_rpc}");
        fleet.faults.heal();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_that_fails_the_hybrid_call_is_missing_from_both_legs() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator();
    for (mode, hybrid_rpc) in [
        (FusionMode::GlobalRank, "ShardLegs"),
        (FusionMode::TwoLevel, "HybridShard"),
    ] {
        let request = HybridSearchRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            text: "zebra".into(),
            vector: fleet.qvec.clone(),
            k: 8,
            legs: Some(HybridLegOptions {
                fusion_mode: mode as i32,
                leg_k: 8,
                ..Default::default()
            }),
            ..Default::default()
        };
        let ask = || async {
            coordinator
                .hybrid_search(Request::new(request.clone()))
                .await
                .map(|response| response.into_inner())
        };
        let whole = ask().await.unwrap();
        assert_eq!(whole.status, QueryStatus::Success as i32, "{hybrid_rpc}");
        assert!(whole.hits.iter().any(|hit| hit.shard == 1), "{hybrid_rpc}");

        let asked_before = fleet.faults.calls(hybrid_rpc);
        fleet.faults.refuse(hybrid_rpc, tonic::Code::Unavailable);
        let partial = ask().await.unwrap();
        fleet.faults.heal();
        assert_eq!(partial.status, QueryStatus::Warn as i32, "{hybrid_rpc}");
        assert_eq!(partial.coverage, coverage(2, 1, 1), "{hybrid_rpc}");
        let detail = format!("{hybrid_rpc} refused by the test");
        assert_eq!(
            partial.issues,
            vec![lost(
                &fleet,
                QueryIssueReason::ShardUnavailable,
                QueryStage::Hybrid,
                &detail
            )],
            "{hybrid_rpc}"
        );
        assert!(!partial.hits.is_empty(), "{hybrid_rpc}");
        for hit in &partial.hits {
            assert_eq!(hit.shard, 0, "{hybrid_rpc}: {hit:?}");
            assert!(hit.doc_id < SHARD_DOCS as u64, "{hybrid_rpc}: {hit:?}");
        }
        assert_eq!(
            fleet.faults.calls(hybrid_rpc),
            asked_before + 1,
            "{hybrid_rpc}: the shard is asked once and not again"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_shard_that_does_not_answer_within_the_shard_timeout_is_left_out_under_a_warning() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator();
    let request = |allow_partial_results| QueryRequest {
        k: 8,
        selection: Some(dense_leaf("vec", &fleet.qvec)),
        allow_partial_results,
        shard_timeout_ms: Some(SHARD_TIMEOUT_MS),
        ..Default::default()
    };
    let whole = query(&coordinator, request(None)).await.unwrap();
    assert_eq!(whole.hits.len(), N_DOCS);

    let one_answer = coordinator.clone().with_stream_search(false);
    fleet.faults.hang("SearchShard");
    let partial = after(SHARD_TIMEOUT_MS, query(&one_answer, request(None))).await;
    let partial = partial.unwrap();
    assert_eq!(partial.status, QueryStatus::Warn as i32);
    assert_eq!(rows(&partial), of_shard_0(rows(&whole)));
    let mut timed_out = coverage(2, 1, 1).unwrap();
    timed_out.timed_out = true;
    assert_eq!(partial.coverage, Some(timed_out));
    assert_eq!(
        partial.issues,
        vec![lost(
            &fleet,
            QueryIssueReason::ShardTimeout,
            QueryStage::Dense,
            "shard 1 exceeded the shard timeout"
        )]
    );
    let error = after(SHARD_TIMEOUT_MS, query(&one_answer, request(Some(false))))
        .await
        .expect_err("no partial answer was accepted");
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");

    // A streamed query searches the shard over its own RPC.
    fleet.faults.hang("StreamSearch");
    let events = streamed_query(&coordinator, Some(request(None)));
    let events = after(SHARD_TIMEOUT_MS, events).await;
    let (_, completion) = stream_parts(&events);
    assert_eq!(completion.status, QueryStatus::Warn as i32);
    let streamed = completion.response.as_ref().expect("a WARN answer");
    assert_eq!(rows(streamed), of_shard_0(rows(&whole)));
    assert_eq!(streamed.coverage, Some(timed_out));
    assert_eq!(
        streamed.issues,
        vec![lost(
            &fleet,
            QueryIssueReason::ShardTimeout,
            QueryStage::Dense,
            "vector stream exceeded the shard timeout"
        )]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_error_that_is_not_about_availability_fails_a_request_that_accepts_a_partial_answer() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator();
    let dense = |selection| QueryRequest {
        k: 8,
        selection: Some(selection),
        allow_partial_results: Some(true),
        ..Default::default()
    };
    let unfiltered = dense(dense_leaf("vec", &fleet.qvec));
    let malformed = dense(composite(
        SelectionOperator::And,
        vec![
            dense_leaf("vec", &fleet.qvec),
            cel_filter("broken", "year >="),
        ],
        None,
    ));
    for (refusal, request, code, reason) in [
        (
            Some(tonic::Code::PermissionDenied),
            unfiltered.clone(),
            tonic::Code::PermissionDenied,
            QueryIssueReason::Unauthorized,
        ),
        (
            Some(tonic::Code::DataLoss),
            unfiltered,
            tonic::Code::DataLoss,
            QueryIssueReason::IntegrityError,
        ),
        (
            None,
            malformed,
            tonic::Code::InvalidArgument,
            QueryIssueReason::InvalidRequest,
        ),
    ] {
        // A unary query searches a shard over one RPC and a streamed query
        // over the other.
        for dense_rpc in ["SearchShard", "StreamSearch"] {
            if let Some(refusal) = refusal {
                fleet.faults.refuse(dense_rpc, refusal);
            }
        }
        let error = query(&coordinator, request.clone())
            .await
            .expect_err("the query has no valid answer");
        assert_eq!(error.code(), code, "{error}");
        let events = streamed_query(&coordinator, Some(request)).await;
        fleet.faults.heal();
        let (_, completion) = stream_parts(&events);
        assert_eq!(completion.status, QueryStatus::Failed as i32, "{code:?}");
        assert!(completion.response.is_none(), "{code:?}");
        assert_eq!(completion.error_code, code as u32);
        assert_eq!(
            completion.issues,
            vec![QueryIssue {
                reason: reason as i32,
                ..Default::default()
            }],
            "{code:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_lost_after_its_floor_pruned_the_others_has_them_asked_again() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator().with_stream_search(false);
    let request = |allow_partial_results| QueryRequest {
        k: 8,
        selection: Some(dense_leaf("vec", &fleet.qvec)),
        allow_partial_results,
        ..Default::default()
    };
    let asked = || fleet.shard_0_calls.calls("SearchShard");
    let whole = query(&coordinator, request(None)).await.unwrap();
    assert_eq!(whole.hits.len(), N_DOCS);
    let one_pass = asked();
    assert!(one_pass > 0, "a dense query searches shard 0");

    // No row scores above the first floor, so shard 0 keeps nothing it had
    // not scored when that floor reached it. The second floor raises
    // nothing: shard 0 never pruned against it.
    let refused = tonic::Code::Unavailable;
    for (floor, passes) in [(f32::MAX, 2), (f32::NEG_INFINITY, 1)] {
        let before = asked();
        fleet
            .faults
            .floor_then_refuse(floor, refused, &fleet.shard_0_calls, before + 1);
        let partial = query(&coordinator, request(None)).await.unwrap();
        assert_eq!(partial.status, QueryStatus::Warn as i32, "floor {floor}");
        assert_eq!(rows(&partial), of_shard_0(rows(&whole)), "floor {floor}");
        assert_eq!(partial.coverage, coverage(2, 1, 1), "floor {floor}");
        assert_eq!(
            partial.issues,
            vec![lost(
                &fleet,
                QueryIssueReason::ShardUnavailable,
                QueryStage::Dense,
                common::faulty_node::FLOOR_THEN_REFUSED
            )],
            "floor {floor}"
        );
        assert_eq!(asked() - before, passes * one_pass, "floor {floor}");

        // Shard 1 fails once shard 0 is asked, so no call of this query reaches
        // shard 0 after it has ended, where the next round would count it.
        fleet
            .faults
            .floor_then_refuse(floor, refused, &fleet.shard_0_calls, asked() + 1);
        let error = query(&coordinator, request(Some(false)))
            .await
            .expect_err("no partial answer was accepted");
        fleet.faults.heal();
        assert_eq!(error.code(), refused, "floor {floor}: {error}");
    }
}

/// Routes that read term statistics before a fan-out that needs every
/// shard.
fn routes_with_a_statistics_round(qvec: &[f32]) -> [(&'static str, SelectionQuery); 3] {
    let both_legs = || vec![dense_leaf("vec", qvec), lexical_leaf("lex", "zebra")];
    let strategy =
        |strategy| composite(SelectionOperator::Unspecified, both_legs(), Some(strategy));
    let must = vec![lexical_leaf("body", "document")];
    [
        ("boolean", boolean(must, Vec::new(), Vec::new(), 0, None)),
        (
            "decomposed",
            composite(
                SelectionOperator::Or,
                both_legs(),
                Some(selection_score_strategy::Strategy::Decomposed(
                    DecomposedScore::default(),
                )),
            ),
        ),
        (
            "cascade",
            strategy(selection_score_strategy::Strategy::Cascade(CascadeScore {
                gate_id: "vec".into(),
            })),
        ),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_route_that_needs_every_shard_fails_at_the_call_its_shard_fails() {
    let fleet = FaultyFleet::start().await;
    let asked = || fleet.faults.calls("TermStats");
    for (route, selection) in routes_with_a_statistics_round(&fleet.qvec) {
        let request = QueryRequest {
            k: 8,
            selection: Some(selection),
            allow_partial_results: Some(true),
            ..Default::default()
        };
        // Each query runs on a coordinator of its own, whose statistics
        // cache is empty: every one makes the same calls.
        let before = asked();
        let whole = query(&fleet.coordinator(), request.clone()).await.unwrap();
        assert_eq!(whole.status, QueryStatus::Success as i32, "{route}");
        let calls = asked() - before;
        assert!(calls >= 2, "{route}: versions, then statistics ({calls})");
        for answered in 0..calls {
            let refused = tonic::Code::Unavailable;
            fleet.faults.refuse_after("TermStats", answered, refused);
            let error = query(&fleet.coordinator(), request.clone())
                .await
                .expect_err("the route cannot answer without the shard");
            fleet.faults.heal();
            assert_eq!(error.code(), refused, "{route} call {answered}: {error}");
            assert!(
                error.message().contains("TermStats refused by the test"),
                "{route} call {answered}: {error}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_that_breaks_in_transit_is_a_shard_that_is_away() {
    let fleet = FaultyFleet::start().await;
    let request = |allow_partial_results| QueryRequest {
        k: 8,
        selection: Some(dense_leaf("vec", &fleet.qvec)),
        allow_partial_results,
        ..Default::default()
    };
    for (streamed, scan) in [(false, "SearchShard"), (true, "StreamSearch")] {
        let coordinator = fleet.coordinator().with_stream_search(streamed);
        let whole = query(&coordinator, request(None)).await.unwrap();
        assert_eq!(whole.status, QueryStatus::Success as i32);

        // The node sends no status: the coordinator makes one of the reset. A
        // `Query` is pinned to the copy its version read found, so no replica
        // would be asked either.
        fleet.faults.break_in_transit(scan);
        let partial = query(&coordinator, request(None)).await.unwrap();
        assert_eq!(partial.status, QueryStatus::Warn as i32);
        assert_eq!(partial.coverage, coverage(2, 1, 1));
        let [issue] = partial.issues.as_slice() else {
            panic!("{:?}", partial.issues);
        };
        let told = (issue.reason, issue.stage, issue.shard);
        let away = QueryIssueReason::ShardUnavailable as i32;
        assert_eq!(told, (away, QueryStage::Dense as i32, Some(1)));
        let error = query(&coordinator, request(Some(false)))
            .await
            .expect_err("no partial answer was accepted");
        assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
        fleet.faults.heal();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_that_breaks_in_transit_fails_a_query_as_a_shard_that_is_away() {
    let fleet = FaultyFleet::start().await;
    let must = vec![lexical_leaf("body", "document")];
    let hybrid = composite(
        SelectionOperator::Or,
        vec![dense_leaf("vec", &fleet.qvec), lexical_leaf("lex", "zebra")],
        Some(selection_score_strategy::Strategy::Rrf(RrfScore::default())),
    );
    // The version read, a scoring round, a boolean evaluation and the
    // hybrid call: none of them is the vector search.
    for (rpc, selection) in [
        ("TermStats", dense_leaf("vec", &fleet.qvec)),
        ("Bm25Query", lexical_leaf("lex", "zebra")),
        (
            "EvaluateBoolean",
            boolean(must, Vec::new(), Vec::new(), 0, None),
        ),
        ("ShardLegs", hybrid),
    ] {
        let request = QueryRequest {
            k: 8,
            selection: Some(selection),
            allow_partial_results: Some(false),
            ..Default::default()
        };
        let coordinator = fleet.coordinator().with_bm25_stream(false);
        let before = fleet.faults.calls(rpc);
        fleet.faults.break_in_transit(rpc);
        let error = query(&coordinator, request)
            .await
            .expect_err("no partial answer was accepted");
        fleet.faults.heal();
        assert!(fleet.faults.calls(rpc) > before, "{rpc}: the call was made");
        assert_eq!(error.code(), tonic::Code::Unavailable, "{rpc}: {error}");
    }
}
