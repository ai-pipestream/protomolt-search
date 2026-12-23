//! The fleet's health after a shard failed a query: whichever call of
//! whichever route the shard failed, the health report names it until its
//! primary is seen well again.

use super::replica_failover::{health, WELL};
use super::*;
use pipestream_search::pb::{HealthStatus, QueryIssueReason, QueryStatus};
use tonic::Code;

type Standing = (bool, HealthStatus, QueryIssueReason);

const AWAY: Standing = (true, HealthStatus::Warn, QueryIssueReason::ShardUnavailable);
const TIMED_OUT: Standing = (true, HealthStatus::Warn, QueryIssueReason::ShardTimeout);

fn strict(selection: SelectionQuery) -> QueryRequest {
    QueryRequest {
        k: 8,
        selection: Some(selection),
        allow_partial_results: Some(false),
        shard_timeout_ms: Some(300),
        ..Default::default()
    }
}

fn hybrid(qvec: &[f32], strategy: selection_score_strategy::Strategy) -> SelectionQuery {
    let legs = vec![dense_leaf("vec", qvec), lexical_leaf("lex", "zebra")];
    composite(SelectionOperator::Or, legs, Some(strategy))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fleet_health_warns_of_a_shard_whose_call_failed_a_query_on_any_route() {
    let fleet = FaultyFleet::start().await;
    let must = vec![lexical_leaf("body", "document")];
    let rrf = selection_score_strategy::Strategy::Rrf(RrfScore::default());
    let decomposed = || selection_score_strategy::Strategy::Decomposed(DecomposedScore::default());
    // A scoring round, a boolean evaluation, the hybrid call, and the two
    // legs of a decomposed hybrid: the lexical call and the dense stream.
    let routes = [
        ("Bm25Query", lexical_leaf("lex", "zebra")),
        (
            "EvaluateBoolean",
            boolean(must, Vec::new(), Vec::new(), 0, None),
        ),
        ("ShardLegs", hybrid(&fleet.qvec, rrf)),
        ("ShardLegs", hybrid(&fleet.qvec, decomposed())),
        ("StreamSearch", hybrid(&fleet.qvec, decomposed())),
    ];
    let mut unmarked = Vec::new();
    for (case, (rpc, selection)) in routes.into_iter().enumerate() {
        for (fault, standing) in [(Some(Code::Unavailable), AWAY), (None, TIMED_OUT)] {
            let coordinator = fleet.coordinator().with_bm25_stream(false);
            let before = fleet.faults.calls(rpc);
            match fault {
                Some(code) => fleet.faults.refuse(rpc, code),
                None => fleet.faults.hang(rpc),
            }
            let error = query(&coordinator, strict(selection.clone()))
                .await
                .expect_err("no partial answer was accepted");
            fleet.faults.heal();
            let told = format!("route {case}, {rpc}, {fault:?}");
            assert!(
                fleet.faults.calls(rpc) > before,
                "{told}: the call was made"
            );
            let code = fault.unwrap_or(Code::DeadlineExceeded);
            assert_eq!(error.code(), code, "{told}: {error}");
            if health(&coordinator).await != (HealthStatus::Warn, vec![WELL, standing]) {
                unmarked.push(told);
            }
        }
    }
    assert!(unmarked.is_empty(), "no health mark: {unmarked:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fleet_health_warns_of_a_shard_that_fails_the_read_that_closes_a_query() {
    let fleet = FaultyFleet::start().await;
    let request = strict(dense_leaf("vec", &fleet.qvec));
    let asked = || fleet.faults.calls("TermStats");
    let before = asked();
    let whole = query(&fleet.coordinator(), request.clone()).await.unwrap();
    assert_eq!(whole.status, QueryStatus::Success as i32);
    let reads = asked() - before;
    assert!(
        reads >= 2,
        "the versions are read, and read again ({reads})"
    );

    // Every read but the last is answered: the rows are merged when the
    // shard fails.
    let coordinator = fleet.coordinator();
    fleet
        .faults
        .refuse_after("TermStats", reads - 1, Code::Unavailable);
    let error = query(&coordinator, request.clone())
        .await
        .expect_err("the versions cannot be confirmed");
    fleet.faults.heal();
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    assert_eq!(asked() - before, 2 * reads, "it failed at the last read");
    let marked = (HealthStatus::Warn, vec![WELL, AWAY]);
    assert_eq!(health(&coordinator).await, marked);
    let well = query(&coordinator, request).await.unwrap();
    assert_eq!(well.status, QueryStatus::Success as i32);
    assert_eq!(
        health(&coordinator).await,
        (HealthStatus::Ok, vec![WELL; 2])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_shard_still_scanning_at_the_shard_timeout_is_marked() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator().with_stream_search(true);
    fleet.faults.hang("StreamSearch");
    fleet.shard_0_calls.hang("StreamSearch");
    let error = query(&coordinator, strict(dense_leaf("vec", &fleet.qvec)))
        .await
        .expect_err("no partial answer was accepted");
    fleet.faults.heal();
    fleet.shard_0_calls.heal();
    assert_eq!(error.code(), Code::DeadlineExceeded, "{error}");
    assert!(error.message().contains("shard 0"), "{error}");
    assert_eq!(
        health(&coordinator).await,
        (HealthStatus::Warn, vec![TIMED_OUT; 2])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_backend_read_asks_a_replica_only_where_the_search_after_it_does() {
    use pipestream_search::pb::QueryStage;
    let fleet = FaultyFleet::start().await;
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k: 8,
        vector: fleet.qvec.clone(),
        ..Default::default()
    };
    let replica_read = || fleet.steady_calls.calls("GetVectorBackend");
    let admission = QueryStage::Admission as i32;
    // The unary search asks the replica of a failed primary, the streamed
    // one primaries only. The read before each does as its search does.
    let unary = (false, QueryIssueReason::ReplicaFailover, coverage(2, 2, 0));
    let streamed = (true, QueryIssueReason::ShardUnavailable, coverage(2, 1, 1));
    for (stream_search, reason, covered) in [unary, streamed] {
        let coordinator = fleet.replicated().with_stream_search(stream_search);
        let before = replica_read();
        fleet.faults.refuse("GetVectorBackend", Code::Unavailable);
        let answer = coordinator.search(Request::new(request.clone())).await;
        fleet.faults.heal();
        let answer = answer.unwrap().into_inner();
        let told = format!("stream_search {stream_search}");
        assert_eq!(replica_read() > before, !stream_search, "{told}");
        assert_eq!(answer.status, QueryStatus::Warn as i32, "{told}");
        let every_row = answer.hits.len() == N_DOCS;
        assert_eq!(every_row, !stream_search, "{told}: {}", answer.hits.len());
        assert_eq!(answer.coverage, covered, "{told}");
        let [issue] = answer.issues.as_slice() else {
            panic!("{told}: {:?}", answer.issues);
        };
        let said = (issue.reason, issue.stage, issue.shard, &issue.target);
        let expected = (reason as i32, admission, Some(1), &fleet.primary);
        assert_eq!(said, expected, "{told}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_that_fails_the_row_count_probe_leaves_the_shard_to_its_search() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated();
    // This call reads the vector backend in the probe only, and accepts a
    // partial answer: a shard that timed out would be left out of it.
    let hybrid = |shard_timeout_ms: u32| HybridSearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        text: "zebra".into(),
        vector: fleet.qvec.clone(),
        k: 8,
        legs: Some(HybridLegOptions {
            fusion_mode: FusionMode::GlobalRank as i32,
            leg_k: 8,
            ..Default::default()
        }),
        shard_timeout_ms: Some(shard_timeout_ms),
        ..Default::default()
    };
    let probed = || fleet.faults.calls("GetVectorBackend");
    let whole = (QueryStatus::Success as i32, coverage(2, 2, 0), Vec::new());
    // A primary that refuses is not waited on through its replica. A copy
    // that fails on its own, either one, leaves the other waited on for as
    // long as the shard timeout lasts: the shard has then said something,
    // and has not timed out.
    let (primary, replica) = (&fleet.faults, &fleet.steady_calls);
    let cases = [
        (primary, replica, Code::FailedPrecondition, 30_000),
        (primary, replica, Code::Internal, 300),
        (replica, primary, Code::Internal, 300),
    ];
    for (case, (fails, hangs, code, shard_timeout_ms)) in cases.into_iter().enumerate() {
        let before = probed();
        fails.refuse("GetVectorBackend", code);
        hangs.hang("GetVectorBackend");
        let started = std::time::Instant::now();
        let answer = coordinator.hybrid_search(Request::new(hybrid(shard_timeout_ms)));
        let answer = answer.await;
        let took = started.elapsed();
        fleet.faults.heal();
        fleet.steady_calls.heal();
        let answer = answer.unwrap().into_inner();
        assert!(
            probed() > before,
            "case {case}, {code:?}: the primary was probed"
        );
        let told = (answer.status, answer.coverage, answer.issues);
        assert_eq!(told, whole, "case {case}, {code:?}");
        assert!(
            took.as_secs() < 30,
            "case {case}, {code:?}: waited {took:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_whose_stream_breaks_after_its_whole_answer_is_neither_marked_nor_blamed() {
    let fleet = FaultyFleet::start().await;
    let decomposed = selection_score_strategy::Strategy::Decomposed(DecomposedScore::default());
    let coordinator = fleet.coordinator().with_bm25_stream(false);
    // Shard 0's dense stream fails once its whole answer is in, while
    // shard 1's still scans: the query fails for shard 1 alone.
    fleet
        .shard_0_calls
        .fail_at_end("StreamSearch", Code::Unavailable);
    fleet.faults.hang("StreamSearch");
    let error = query(&coordinator, strict(hybrid(&fleet.qvec, decomposed)))
        .await
        .expect_err("shard 1 never answers");
    fleet.shard_0_calls.heal();
    fleet.faults.heal();
    assert_eq!(error.code(), Code::DeadlineExceeded, "{error}");
    assert_eq!(
        health(&coordinator).await,
        (HealthStatus::Warn, vec![WELL, TIMED_OUT])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_that_finished_first_resolves_its_rows_after_another_timed_out() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator().with_stream_search(true);
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k: 8,
        vector: fleet.qvec.clone(),
        include_rerank_candidate: true,
        allow_partial_results: Some(true),
        shard_timeout_ms: Some(300),
        ..Default::default()
    };
    // Shard 1 never answers. Shard 0 finished its scan long before the
    // shard timeout, and is asked to resolve its rows only after it.
    fleet.faults.hang("StreamSearch");
    let answer = coordinator.search(Request::new(request)).await;
    fleet.faults.heal();
    let answer = answer.unwrap().into_inner();
    assert_eq!(answer.status, QueryStatus::Warn as i32);
    assert_eq!(answer.hits.len(), SHARD_DOCS, "shard 0's rows");
    let timed_out = coverage(2, 1, 1).map(|counted| pipestream_search::pb::QueryCoverage {
        timed_out: true,
        ..counted
    });
    assert_eq!(answer.coverage, timed_out);
    let [issue] = answer.issues.as_slice() else {
        panic!("{:?}", answer.issues);
    };
    let lost = (QueryIssueReason::ShardTimeout as i32, Some(1));
    assert_eq!((issue.reason, issue.shard), lost);
    assert_eq!(
        health(&coordinator).await,
        (HealthStatus::Warn, vec![WELL, TIMED_OUT])
    );
    held_to_the_query_deadline(&fleet.shard_0_calls, 300);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_decomposed_hybrid_asks_its_shards_to_hold_their_rows_to_the_query_deadline() {
    let fleet = FaultyFleet::start().await;
    let request = HybridSearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        text: "zebra".into(),
        vector: fleet.qvec.clone(),
        k: 8,
        legs: Some(HybridLegOptions {
            fusion_mode: FusionMode::Decomposed as i32,
            leg_k: 8,
            ..Default::default()
        }),
        include_rerank_candidate: true,
        shard_timeout_ms: Some(300),
        ..Default::default()
    };
    let coordinator = fleet.coordinator();
    let answer = coordinator.hybrid_search(Request::new(request)).await;
    let answer = answer.unwrap().into_inner();
    assert_eq!(answer.status, QueryStatus::Success as i32);
    held_to_the_query_deadline(&fleet.shard_0_calls, 300);
    held_to_the_query_deadline(&fleet.faults, 300);
}

/// Every stream `calls` saw open asked its node to hold the rows of its
/// scan for the identity exchange far past the shard timeout and no longer
/// than the query may last: to the query deadline, which no request here
/// sets apart from the default.
fn held_to_the_query_deadline(calls: &Faults, shard_timeout_ms: u32) {
    let windows = calls.windows();
    let query_ms = pipestream_search::coordinator::DEFAULT_SAFETY_TIMEOUT.as_millis() as u32;
    let to_the_deadline = 100 * shard_timeout_ms..=query_ms;
    let held = |window: &Option<u32>| window.is_some_and(|ms| to_the_deadline.contains(&ms));
    assert!(
        !windows.is_empty() && windows.iter().all(held),
        "{windows:?}"
    );
}
