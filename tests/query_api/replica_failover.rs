//! A primary that fails while its replica answers: every row under a
//! warning, fleet health that says so until the primary is seen well
//! again, and no paging across the warning.

use super::*;
use pipestream_search::pb::{
    ClusterHealthRequest, HealthStatus, QueryIssue, QueryIssueReason, QueryStage, QueryStatus,
};

const REFUSED: &str = "TermStats refused by the test";

fn dense_page(qvec: &[f32], k: u32, cursor: &str) -> QueryRequest {
    QueryRequest {
        k,
        selection: Some(dense_leaf("vec", qvec)),
        cursor: cursor.to_string(),
        ..Default::default()
    }
}

/// The fleet's status and, per target in report order, whether it answered
/// the probe, its status, and the reason of the issue standing against it.
async fn health(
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

const WELL: (bool, HealthStatus, QueryIssueReason) =
    (true, HealthStatus::Ok, QueryIssueReason::Unspecified);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fleet_health_warns_of_a_shard_a_query_went_on_without_until_it_is_seen_well() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator();
    let ask = || {
        query(
            &coordinator,
            QueryRequest {
                shard_timeout_ms: Some(300),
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
    for (fleet_status, shard) in [
        (HealthStatus::Critical, unavailable),
        (HealthStatus::Warn, timed_out),
    ] {
        if shard == unavailable {
            fleet.faults.take_down(tonic::Code::Unavailable);
        } else {
            fleet.faults.hang("SearchShard");
        }
        let partial = ask().await.unwrap();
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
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
