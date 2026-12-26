//! A plain vector search asks each shard what it holds. Once the coordinator
//! knows the shards, the scan goes out beside that read, and the answer is
//! the one a search gives that reads first.

use super::*;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::{QueryStatus, SearchResponse};
use tonic::Code;

const READ: &str = "GetVectorBackend";

fn request(fleet: &FaultyFleet) -> SearchRequest {
    SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k: N_DOCS as u32,
        vector: fleet.qvec.clone(),
        shard_timeout_ms: Some(SHARD_TIMEOUT_MS),
        ..Default::default()
    }
}

async fn search(
    coordinator: &CoordinatorServiceImpl,
    fleet: &FaultyFleet,
) -> Result<SearchResponse, tonic::Status> {
    let answer = coordinator.search(Request::new(request(fleet))).await;
    answer.map(tonic::Response::into_inner)
}

/// What a caller sees of an answer: its rows, and what it says of the
/// shards, or the error.
fn told(answer: Result<SearchResponse, tonic::Status>) -> String {
    match answer {
        Err(error) => format!("{:?}: {}", error.code(), error.message()),
        Ok(answer) => {
            let rows = answer.hits.iter().map(|hit| (hit.vector_id, hit.score));
            let issues = answer
                .issues
                .iter()
                .map(|one| (one.reason, one.shard, one.rows_retained));
            format!(
                "{} {:?} {:?} {:?}",
                answer.status,
                answer.coverage,
                rows.collect::<Vec<_>>(),
                issues.collect::<Vec<_>>()
            )
        }
    }
}

const ROUTES: [(bool, &str); 2] = [(false, "SearchShard"), (true, "StreamSearch")];

#[tokio::test(start_paused = true)]
async fn the_scan_starts_while_a_known_shard_still_says_what_it_holds() {
    let fleet = FaultyFleet::start().await;
    for (streamed, scan) in ROUTES {
        let coordinator = fleet.coordinator().with_stream_search(streamed);
        let scans = || fleet.faults.calls(scan);
        let mut whole = Vec::new();
        // The first search finds the shards unknown, and reads first.
        for (search_no, beside) in [(1, 0), (2, 1)] {
            let (reads, before) = (fleet.faults.calls(READ), scans());
            fleet.faults.hold(READ);
            let answer = search(&coordinator, &fleet);
            tokio::pin!(answer);
            // The clock moves on once nothing is left to do but wait.
            let held = std::time::Duration::from_millis(u64::from(SHARD_TIMEOUT_MS) / 2);
            let early = tokio::time::timeout(held, &mut answer).await;
            assert!(early.is_err(), "{scan} {search_no}: not without the read");
            assert_eq!(fleet.faults.calls(READ), reads + 1, "{scan} {search_no}");
            assert_eq!(scans(), before + beside, "{scan} {search_no}");
            fleet.faults.heal();
            whole.push(told(answer.await));
            assert_eq!(scans(), before + 1, "{scan} {search_no}: one scan");
        }
        assert_eq!(whole[0], whole[1], "{scan}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_failed_read_ends_a_search_as_when_the_read_comes_first() {
    let fleet = FaultyFleet::start().await;
    for (streamed, scan) in ROUTES {
        for replicated in [false, true] {
            for fault in [
                Some(Code::Unavailable),
                Some(Code::PermissionDenied),
                Some(Code::DataLoss),
                None,
            ] {
                let mut answers = Vec::new();
                for known in [false, true] {
                    let coordinator = match replicated {
                        true => fleet.replicated(),
                        false => fleet.coordinator(),
                    };
                    let coordinator = coordinator.with_stream_search(streamed);
                    if known {
                        search(&coordinator, &fleet).await.unwrap();
                    }
                    match fault {
                        Some(code) => fleet.faults.refuse(READ, code),
                        None => fleet.faults.hang(READ),
                    }
                    let started = tokio::time::Instant::now();
                    let answer = search(&coordinator, &fleet).await;
                    answers.push((told(answer), started.elapsed().as_millis()));
                    fleet.faults.heal();
                }
                let case = format!("{scan}, replica {replicated}, {fault:?}");
                assert_eq!(answers[0], answers[1], "{case}");
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_shard_known_to_fail_is_read_before_it_is_searched() {
    let fleet = FaultyFleet::start().await;
    for (streamed, scan) in ROUTES {
        let coordinator = fleet.coordinator().with_stream_search(streamed);
        search(&coordinator, &fleet).await.unwrap();
        fleet.faults.refuse(READ, Code::Unavailable);
        let scans = || fleet.shard_0_calls.calls(scan);
        let mut asked = Vec::new();
        for _ in 0..2 {
            let before = scans();
            let partial = search(&coordinator, &fleet).await.unwrap();
            assert_eq!(partial.status, QueryStatus::Warn as i32, "{scan}");
            assert_eq!(partial.coverage, coverage(2, 1, 1), "{scan}");
            asked.push(scans() - before);
        }
        fleet.faults.heal();
        // The first of them had its scan out already and ran it again.
        assert_eq!(asked, [2, 1], "{scan}");
    }
}

/// The scan of a shard breaks after its rows came, and then the read of that
/// shard fails too: the answer must not count rows of the dropped scan.
#[tokio::test(start_paused = true)]
async fn a_scan_dropped_for_the_read_leaves_nothing_in_the_answer() {
    let fleet = FaultyFleet::start().await;
    let mut answers = Vec::new();
    for known in [false, true] {
        let coordinator = fleet.coordinator().with_stream_search(true);
        if known {
            search(&coordinator, &fleet).await.unwrap();
        }
        let scans = fleet.shard_0_calls.calls("StreamSearch");
        let late = std::time::Duration::from_millis(u64::from(SHARD_TIMEOUT_MS) / 4);
        fleet.faults.rows_then_fail(Code::Unavailable);
        fleet.faults.refuse_late(READ, late, Code::Unavailable);
        answers.push(told(search(&coordinator, &fleet).await));
        fleet.faults.heal();
        let scans = fleet.shard_0_calls.calls("StreamSearch") - scans;
        assert_eq!(scans, 1 + usize::from(known), "known {known}");
    }
    assert_eq!(answers[0], answers[1]);
}

#[tokio::test(start_paused = true)]
async fn a_known_shard_that_lost_its_vectors_is_still_refused() {
    let fleet = FaultyFleet::start().await;
    let coordinators = ROUTES.map(|(streamed, _)| fleet.coordinator().with_stream_search(streamed));
    for coordinator in &coordinators {
        search(coordinator, &fleet).await.unwrap();
    }
    let spec = fleet_shard_spec(
        1,
        false,
        pipestream_search::analyzer::TURBO_ANALYSIS_BACKEND,
    );
    fleet
        .faults
        .restart_as(NodeServiceImpl::new(None, spec.config));
    for coordinator in &coordinators {
        let refused = search(coordinator, &fleet).await.unwrap_err();
        assert_eq!(refused.code(), Code::FailedPrecondition, "{refused}");
        assert!(
            refused
                .message()
                .contains("has no vector backend configured"),
            "{refused}"
        );
    }
}

/// A shard's replica answers for its primary, first in the scan and then in
/// the read beside it. The scan runs again, and the answer tells each
/// failover once.
#[tokio::test(start_paused = true)]
async fn a_replica_that_answered_for_a_dropped_scan_is_told_once() {
    let fleet = FaultyFleet::start().await;
    for (streamed, scan) in ROUTES {
        let mut answers = Vec::new();
        for known in [false, true] {
            let coordinator = fleet.replicated().with_stream_search(streamed);
            if known {
                search(&coordinator, &fleet).await.unwrap();
            }
            let scans = fleet.steady_calls.calls(scan);
            let late = std::time::Duration::from_millis(u64::from(SHARD_TIMEOUT_MS) / 4);
            fleet.faults.refuse(scan, Code::Unavailable);
            fleet.faults.refuse_late(READ, late, Code::Unavailable);
            answers.push(told(search(&coordinator, &fleet).await));
            fleet.faults.heal();
            let scans = fleet.steady_calls.calls(scan) - scans;
            assert_eq!(scans, 1 + usize::from(known), "{scan}, known {known}");
        }
        assert_eq!(answers[0], answers[1], "{scan}");
    }
}

/// A shard's primary fails the scan that is dropped and answers the one that
/// replaces it. No row of the answer is a replica's, so only the read, which
/// the replica did answer, is told of.
#[tokio::test(start_paused = true)]
async fn a_failover_of_a_dropped_scan_is_not_told_when_the_primary_answers_the_next() {
    let fleet = FaultyFleet::start().await;
    for (streamed, scan) in ROUTES {
        let coordinator = fleet.replicated().with_stream_search(streamed);
        search(&coordinator, &fleet).await.unwrap();
        let late = std::time::Duration::from_millis(u64::from(SHARD_TIMEOUT_MS) / 4);
        let (primary, replica) = (fleet.faults.calls(scan), fleet.steady_calls.calls(scan));
        fleet.faults.refuse_next(scan, 1, Code::Unavailable);
        fleet.faults.refuse_late(READ, late, Code::Unavailable);
        let answer = search(&coordinator, &fleet).await.unwrap();
        fleet.faults.heal();
        assert_eq!(fleet.faults.calls(scan) - primary, 2, "{scan}");
        assert_eq!(fleet.steady_calls.calls(scan) - replica, 1, "{scan}");
        let told: Vec<_> = answer
            .issues
            .iter()
            .map(|issue| (issue.reason(), issue.stage(), issue.shard))
            .collect();
        let failover = pipestream_search::pb::QueryIssueReason::ReplicaFailover;
        let admission = pipestream_search::pb::QueryStage::Admission;
        assert_eq!(told, [(failover, admission, Some(1))], "{scan}");
    }
}
