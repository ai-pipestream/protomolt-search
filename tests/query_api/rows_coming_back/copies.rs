//! The two copies of a shard while one of them is bringing rows back.

use super::*;

/// A copy of the shard has the sealed rows alone and no word of the others, so
/// it does not answer for the shard while they are coming back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_does_not_hide_that_rows_are_coming_back() {
    let fleet = Restarted::start("coming_back_replica").await;
    let copy = fleet_shard_spec(1, false, TURBO_ANALYSIS_BACKEND);
    let (copy, _copy) = start_shard(copy).await;
    let coordinator = fleet.coordinator().with_replicas(vec![None, Some(copy)]);
    for streaming in [false, true] {
        let coordinator = coordinator.clone().with_stream_search(streaming);
        for (route, answer) in ask_all(&coordinator, &fleet.qvec, Some(false)).await {
            assert_refused(&route, &answer.expect_err(&route));
        }
    }
    for (route, answer) in ask_all(&coordinator, &fleet.qvec, None).await {
        let said = answer.unwrap_or_else(|error| panic!("{route}: {error}"));
        assert_says_so(&route, &said, &fleet.addrs[1]);
    }
}

/// Whether the shards' replicas answer on `route`: those of a vector search
/// alone. Words are asked of the primaries.
fn asks_replicas(route: &str) -> bool {
    let shape = route.trim_end_matches(", shards streaming");
    let shape = shape.trim_start_matches("QueryStream ");
    ["dense", "fp32", "Search"].contains(&shape)
}

/// The shard's primary is gone, and the copy that answers for it is the one
/// that has started again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_that_stands_in_for_its_primary_says_which_rows_it_lacks() {
    let fleet = Restarted::start("coming_back_stand_in").await;
    let nobody = common::held_port::hold();
    let gone = format!("http://{}", nobody.addr);
    let copy = fleet.addrs[1].clone();
    let coordinator = fleet
        .over(vec![fleet.addrs[0].clone(), gone])
        .with_replicas(vec![None, Some(copy.clone())]);
    let mut stood_in = 0;
    for (route, answer) in ask_all(&coordinator, &fleet.qvec, None).await {
        if !asks_replicas(&route) {
            continue;
        }
        stood_in += 1;
        let mut said = answer.unwrap_or_else(|error| panic!("{route}: {error}"));
        assert_eq!(said.coverage, counted(2, 1, 1), "{route}");
        let failover = QueryIssueReason::ReplicaFailover as i32;
        let issues = said.issues.len();
        said.issues.retain(|issue| issue.reason != failover);
        assert!(said.issues.len() < issues, "{route}: who answered");
        assert_says_so(&route, &said, &copy);
    }
    assert_eq!(stood_in, 10, "each of the five routes, streamed and not");
    for (route, answer) in ask_all(&coordinator, &fleet.qvec, Some(false)).await {
        if asks_replicas(&route) {
            assert_refused(&route, &answer.expect_err(&route));
        }
    }
}
