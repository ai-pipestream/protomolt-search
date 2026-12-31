//! A primary that fails while its replica answers: every row under a
//! warning, fleet health that says so until the primary is seen well
//! again, and no paging across the warning. And the failures a replica is
//! not asked about.
//!
//! On a paused clock, which moves on only when the runtime has nothing left
//! to do: a shard timeout runs out once every copy that answers has
//! answered, however slow the machine is.

use super::*;
use common::in_process_node::after;
use pipestream_search::pb::{
    ClusterHealthRequest, HealthStatus, QueryCoverage, QueryIssue, QueryIssueReason, QueryStage,
    QueryStatus, ScoredHit, SearchRequest,
};
use tonic::Code;

const REFUSED: &str = "TermStats refused by the test";

pub(crate) fn dense_page(qvec: &[f32], k: u32, cursor: &str) -> QueryRequest {
    QueryRequest {
        k,
        selection: Some(dense_leaf("vec", qvec)),
        cursor: cursor.to_string(),
        ..Default::default()
    }
}

/// The fleet's status and, per target in report order, whether it answered
/// the probe, its status, and the reason of the issue standing against it.
pub(crate) async fn health(
    coordinator: &CoordinatorServiceImpl,
) -> (HealthStatus, Vec<(bool, HealthStatus, QueryIssueReason)>) {
    let report = coordinator
        .cluster_health(Request::new(ClusterHealthRequest {
            collection: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let targets = report
        .targets
        .iter()
        .map(|target| {
            (
                target.reachable,
                HealthStatus::try_from(target.status).unwrap(),
                QueryIssueReason::try_from(target.standing_issue).unwrap(),
            )
        })
        .collect();
    (HealthStatus::try_from(report.status).unwrap(), targets)
}

pub(crate) const WELL: (bool, HealthStatus, QueryIssueReason) =
    (true, HealthStatus::Ok, QueryIssueReason::Unspecified);

#[tokio::test(start_paused = true)]
async fn a_replica_answers_for_a_failed_primary_with_every_row_under_a_warning() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated();
    let hybrid = composite(
        SelectionOperator::Or,
        vec![dense_leaf("vec", &fleet.qvec), lexical_leaf("lex", "zebra")],
        Some(selection_score_strategy::Strategy::Rrf(RrfScore::default())),
    );
    for (name, selection) in [
        ("dense", dense_leaf("vec", &fleet.qvec)),
        ("lexical", lexical_leaf("lex", "zebra")),
        ("hybrid", hybrid),
    ] {
        // A replica's answer is whole, so it stands even for a request
        // that refuses a partial one.
        let request = QueryRequest {
            k: 8,
            selection: Some(selection),
            allow_partial_results: Some(false),
            ..Default::default()
        };
        let well = query(&coordinator, request.clone()).await.unwrap();
        assert_eq!(well.status, QueryStatus::Success as i32, "{name}");
        assert!(well.issues.is_empty(), "{name}");

        fleet.faults.take_down(tonic::Code::Unavailable);
        let failed_over = query(&coordinator, request).await.unwrap();
        fleet.faults.heal();
        assert_eq!(failed_over.status, QueryStatus::Warn as i32, "{name}");
        assert_eq!(rows(&failed_over), rows(&well), "{name}: the same rows");
        assert_eq!(failed_over.coverage, coverage(2, 2, 0), "{name}");
        assert_eq!(
            failed_over.issues,
            vec![QueryIssue {
                reason: QueryIssueReason::ReplicaFailover as i32,
                stage: QueryStage::Admission as i32,
                shard: Some(1),
                target: fleet.primary.clone(),
                detail: REFUSED.into(),
                rows_retained: 0,
            }],
            "{name}"
        );
        assert!(failed_over.next_cursor.is_empty(), "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn fleet_health_warns_of_a_failover_until_a_probe_and_a_query_find_the_primary_well() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated();
    let ask = || query(&coordinator, dense_page(&fleet.qvec, 8, ""));
    assert_eq!(
        health(&coordinator).await,
        (HealthStatus::Ok, vec![WELL; 3])
    );

    fleet.faults.take_down(tonic::Code::Unavailable);
    assert_eq!(ask().await.unwrap().status, QueryStatus::Warn as i32);
    let failover = QueryIssueReason::ReplicaFailover;
    assert_eq!(
        health(&coordinator).await,
        (
            HealthStatus::Warn,
            vec![WELL, (false, HealthStatus::Critical, failover), WELL]
        ),
        "the replica still answers for the shard"
    );

    fleet.faults.heal();
    assert_eq!(
        health(&coordinator).await,
        (
            HealthStatus::Warn,
            vec![WELL, (true, HealthStatus::Warn, failover), WELL]
        ),
        "a probe alone does not clear the issue"
    );
    assert_eq!(ask().await.unwrap().status, QueryStatus::Success as i32);
    assert_eq!(
        health(&coordinator).await,
        (HealthStatus::Ok, vec![WELL; 3])
    );
}

#[tokio::test(start_paused = true)]
async fn fleet_health_warns_of_a_shard_a_query_went_on_without_until_it_is_seen_well() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator();
    let ask = || {
        query(
            &coordinator,
            QueryRequest {
                shard_timeout_ms: Some(SHARD_TIMEOUT_MS),
                ..dense_page(&fleet.qvec, 8, "")
            },
        )
    };
    // A shard that refuses every call answers no probe either, so nothing
    // answers for it; a shard that only leaves the search unanswered does.
    let unavailable = (
        false,
        HealthStatus::Critical,
        QueryIssueReason::ShardUnavailable,
    );
    let timed_out = (true, HealthStatus::Warn, QueryIssueReason::ShardTimeout);
    for (fleet_status, shard, wait) in [
        (HealthStatus::Critical, unavailable, 0),
        (HealthStatus::Warn, timed_out, SHARD_TIMEOUT_MS),
    ] {
        if shard == unavailable {
            fleet.faults.take_down(tonic::Code::Unavailable);
        } else {
            fleet.faults.hang("StreamSearch");
        }
        let partial = after(wait, ask()).await.unwrap();
        assert_eq!(partial.status, QueryStatus::Warn as i32, "{shard:?}");
        assert_eq!(partial.issues[0].reason, shard.2 as i32);
        assert_eq!(
            health(&coordinator).await,
            (fleet_status, vec![WELL, shard])
        );

        fleet.faults.heal();
        assert_eq!(ask().await.unwrap().status, QueryStatus::Success as i32);
        assert_eq!(
            health(&coordinator).await,
            (HealthStatus::Ok, vec![WELL; 2]),
            "{shard:?}: the query and then this probe both found it well"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_cursor_neither_starts_from_nor_continues_onto_a_page_served_under_a_warning() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated();
    let page = |cursor: &str| query(&coordinator, dense_page(&fleet.qvec, 3, cursor));
    let first = page("").await.unwrap();
    assert_eq!(first.status, QueryStatus::Success as i32);
    assert!(!first.next_cursor.is_empty());
    let second = page(&first.next_cursor).await.unwrap();
    assert_eq!(second.status, QueryStatus::Success as i32);
    assert_eq!(second.hits.len(), 3);

    fleet.faults.take_down(tonic::Code::Unavailable);
    let warned = page("").await.unwrap();
    assert_eq!(warned.status, QueryStatus::Warn as i32);
    assert_eq!(rows(&warned), rows(&first), "the replica's rows are whole");
    assert!(warned.next_cursor.is_empty(), "no cursor from a warning");
    let refused = page(&first.next_cursor).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
    assert!(
        refused
            .message()
            .contains("a cursor continues only a complete answer"),
        "{refused}"
    );

    fleet.faults.heal();
    let resumed = page(&first.next_cursor).await.unwrap();
    assert_eq!(resumed.status, QueryStatus::Success as i32);
    assert_eq!(rows(&resumed), rows(&second));
}

/// What an answer says of itself: its status, rows, coverage and issues.
pub(crate) type Told = (i32, Vec<(u64, u32)>, Option<QueryCoverage>, Vec<QueryIssue>);

/// The ways a replica comes to answer, each with the call its primary
/// has to fail and the stage the failover is reported under. A plain
/// search fails over in its shard call, or in its shard's stream. A `Query` pins each shard to the
/// copy that answers its version read, and asks no other copy after that.
pub(crate) const ROUTES: [(&str, &str, QueryStage); 3] = [
    ("search", "SearchShard", QueryStage::Dense),
    ("streamed search", "StreamSearch", QueryStage::Dense),
    ("query", "TermStats", QueryStage::Admission),
];

async fn ask(fleet: &FaultyFleet, route: &str) -> Result<Told, tonic::Status> {
    ask_of(&fleet.replicated(), fleet, route).await
}

pub(crate) async fn ask_of(
    coordinator: &CoordinatorServiceImpl,
    fleet: &FaultyFleet,
    route: &str,
) -> Result<Told, tonic::Status> {
    if route == "query" {
        let request = QueryRequest {
            shard_timeout_ms: Some(SHARD_TIMEOUT_MS),
            ..dense_page(&fleet.qvec, 8, "")
        };
        let answer = query(coordinator, request).await?;
        return Ok((answer.status, rows(&answer), answer.coverage, answer.issues));
    }
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k: 8,
        vector: fleet.qvec.clone(),
        shard_timeout_ms: Some(SHARD_TIMEOUT_MS),
        ..Default::default()
    };
    let streamed = route == "streamed search";
    let answer = coordinator
        .clone()
        .with_stream_search(streamed)
        .search(Request::new(request))
        .await?
        .into_inner();
    let score = |hit: &ScoredHit| (hit.vector_id, hit.score.to_bits());
    let rows = answer.hits.iter().map(score).collect();
    Ok((answer.status, rows, answer.coverage, answer.issues))
}

#[tokio::test(start_paused = true)]
async fn a_replica_answers_for_a_primary_whose_call_breaks_or_fails_on_its_own() {
    let fleet = FaultyFleet::start().await;
    for (route, rpc, stage) in ROUTES {
        let well = ask(&fleet, route).await.unwrap();
        assert_eq!(well.0, QueryStatus::Success as i32, "{route}");
        // A reset stream, and three errors a shard gives of its own copy.
        let own = [Code::Aborted, Code::Internal, Code::DataLoss].map(Some);
        for fault in std::iter::once(None).chain(own) {
            match fault {
                None => fleet.faults.break_in_transit(rpc),
                Some(code) => fleet.faults.refuse(rpc, code),
            }
            let (status, rows, covered, issues) = after(0, ask(&fleet, route)).await.unwrap();
            fleet.faults.heal();
            let case = format!("{route}, {fault:?}");
            assert_eq!(status, QueryStatus::Warn as i32, "{case}");
            assert_eq!(rows, well.1, "{case}: the same rows");
            assert_eq!(covered, coverage(2, 2, 0), "{case}");
            let [issue] = issues.as_slice() else {
                panic!("{case}: {issues:?}");
            };
            let told = (issue.reason, issue.stage, issue.shard, &issue.target);
            let failover = QueryIssueReason::ReplicaFailover as i32;
            let of_the_primary = (failover, stage as i32, Some(1), &fleet.primary);
            assert_eq!(told, of_the_primary, "{case}");
            assert!(!issue.detail.is_empty(), "{case}: the primary's error");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_primary_that_refuses_the_request_or_runs_out_the_timeout_leaves_its_call_to_no_replica()
{
    let fleet = FaultyFleet::start().await;
    for (route, rpc, _) in ROUTES {
        let well = ask(&fleet, route).await.unwrap();
        assert_eq!(well.0, QueryStatus::Success as i32, "{route}");
        let asked = || fleet.steady_calls.calls(rpc);
        assert_eq!(asked(), 0, "{route}: the primary answered");
        for code in [
            Code::InvalidArgument,
            Code::PermissionDenied,
            Code::FailedPrecondition,
        ] {
            fleet.faults.refuse(rpc, code);
            let refused = after(0, ask(&fleet, route)).await.unwrap_err();
            fleet.faults.heal();
            assert_eq!(refused.code(), code, "{route}: {refused}");
            assert_eq!(asked(), 0, "{route}, {code:?}");
        }
        // A primary that says nothing runs out the shard timeout its
        // replica shares with it. A `Query` then starts over on the replica.
        fleet.faults.hang(rpc);
        let answer = after(SHARD_TIMEOUT_MS, ask(&fleet, route)).await;
        let (status, rows, _, issues) = answer.unwrap();
        fleet.faults.heal();
        assert_eq!(status, QueryStatus::Warn as i32, "{route}");
        let reasons: Vec<_> = issues.iter().map(|issue| issue.reason()).collect();
        if route == "query" {
            use QueryIssueReason::{ReplicaFailover, StartedOver};
            assert_eq!(rows, well.1, "{route}");
            assert_eq!(reasons, [StartedOver, ReplicaFailover], "{route}");
            continue;
        }
        assert!(rows.len() < well.1.len(), "{route}: shard 1's rows");
        assert_eq!(reasons, [QueryIssueReason::ShardTimeout], "{route}");
        assert_eq!(
            asked(),
            0,
            "{route}: the timeout was the primary's to spend"
        );
    }
    // The backend read that opens a plain search follows the same rule.
    let asked = || fleet.steady_calls.calls("GetVectorBackend");
    let before = asked();
    fleet
        .faults
        .refuse("GetVectorBackend", Code::PermissionDenied);
    let refused = ask(&fleet, "search").await.unwrap_err();
    fleet.faults.heal();
    assert_eq!(refused.code(), Code::PermissionDenied, "{refused}");
    assert_eq!(asked(), before, "the backend read");
}

/// Whether `answer` is the `DATA_LOSS` one copy reported, told beside the
/// timeout of the copy that stayed silent.
fn the_bad_copys_error(answer: &Result<Told, tonic::Status>) -> bool {
    let Err(error) = answer else {
        return false;
    };
    let told = error.message();
    let both = told.contains("refused by the test") && told.contains("exceeded the shard timeout");
    error.code() == Code::DataLoss && both
}

#[tokio::test(start_paused = true)]
async fn an_error_of_the_primary_stands_when_its_replica_never_answers() {
    let fleet = FaultyFleet::start().await;
    // The shard call of a plain search, the version read of a `Query`,
    // and the backend read that opens a plain search. The request accepts
    // a partial answer, and a bad copy is not a shard that is slow.
    let calls = [
        ("search", "SearchShard"),
        ("streamed search", "StreamSearch"),
        ("query", "TermStats"),
        ("search", "GetVectorBackend"),
    ];
    let mut replaced = Vec::new();
    for (route, rpc) in calls {
        fleet.faults.refuse(rpc, Code::DataLoss);
        fleet.steady_calls.hang(rpc);
        let answer = after(SHARD_TIMEOUT_MS, ask(&fleet, route)).await;
        fleet.faults.heal();
        fleet.steady_calls.heal();
        if !the_bad_copys_error(&answer) {
            replaced.push(format!("{rpc}: {answer:?}"));
        }
    }
    assert!(
        replaced.is_empty(),
        "not the primary's error: {replaced:#?}"
    );
}

#[tokio::test(start_paused = true)]
async fn an_error_of_a_hedged_replica_stands_when_its_primary_never_answers() {
    use pipestream_search::coordinator::FanoutLimits;
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated().with_limits(FanoutLimits {
        hedge_delay: Some(std::time::Duration::from_millis(20)),
        ..Default::default()
    });
    // The hedged calls: the replica is asked beside a primary that is
    // slow, reports a bad copy, and the primary then says nothing at all.
    let mut replaced = Vec::new();
    for (route, rpc) in [
        ("search", "SearchShard"),
        ("streamed search", "StreamSearch"),
        ("query", "TermStats"),
    ] {
        let asked = fleet.steady_calls.calls(rpc);
        fleet.faults.hang(rpc);
        fleet.steady_calls.refuse(rpc, Code::DataLoss);
        let answer = after(SHARD_TIMEOUT_MS, ask_of(&coordinator, &fleet, route)).await;
        fleet.faults.heal();
        fleet.steady_calls.heal();
        assert!(fleet.steady_calls.calls(rpc) > asked, "{rpc}: hedged");
        if !the_bad_copys_error(&answer) {
            replaced.push(format!("{rpc}: {answer:?}"));
        }
    }
    assert!(
        replaced.is_empty(),
        "not the replica's error: {replaced:#?}"
    );
}

#[tokio::test(start_paused = true)]
async fn fleet_health_warns_of_a_shard_whose_timeout_failed_a_query() {
    let fleet = FaultyFleet::start().await;
    let strict = QueryRequest {
        shard_timeout_ms: Some(SHARD_TIMEOUT_MS),
        allow_partial_results: Some(false),
        ..dense_page(&fleet.qvec, 8, "")
    };
    for (search_rpc, streamed) in [("SearchShard", false), ("StreamSearch", true)] {
        let coordinator = fleet.coordinator().with_stream_search(streamed);
        fleet.faults.hang(search_rpc);
        let error = after(SHARD_TIMEOUT_MS, query(&coordinator, strict.clone()))
            .await
            .expect_err("no partial answer was accepted");
        fleet.faults.heal();
        assert_eq!(error.code(), Code::DeadlineExceeded, "{error}");
        let timed_out = (true, HealthStatus::Warn, QueryIssueReason::ShardTimeout);
        assert_eq!(
            health(&coordinator).await,
            (HealthStatus::Warn, vec![WELL, timed_out]),
            "{search_rpc}"
        );
        let well = query(&coordinator, strict.clone()).await.unwrap();
        assert_eq!(well.status, QueryStatus::Success as i32, "{search_rpc}");
        assert_eq!(
            health(&coordinator).await,
            (HealthStatus::Ok, vec![WELL; 2]),
            "{search_rpc}"
        );
    }
}
