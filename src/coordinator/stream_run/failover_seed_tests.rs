//! A shard that fails over during a `SEEDED_CAP` run. Every stream opens at
//! the seeded cap, and the seed's rows wait for the streams to end. The
//! failed-over shard's seed rows were its primary's and stay out: its replica
//! sent the rows of the shard that can enter the answer, under its own ids.
//! When the rows at hand do not prove the cap, the run is not used.

use super::*;
use crate::coordinator::vector_fanout::{Seed, ShardDone};
use crate::pb::{FloorPruneMode, ScoredHit, SearchShardDone};

const PRIMARY_OF_0: CopyTag = CopyTag::primary(0);
const REPLICA_OF_1: CopyTag = CopyTag::replica(1);
/// Just under 0.80.
const CAP: f32 = 0.80_f32.next_down();

fn seeded_filters(cap: f32) -> RequestFilters {
    RequestFilters {
        floor_prune_mode: FloorPruneMode::SeededCap,
        prune_floor: Some(cap),
        ..Default::default()
    }
}

fn seeded_query(filters: &RequestFilters) -> StreamQuery<'_> {
    StreamQuery {
        request_id: "seeded-failover",
        vector: &[1.0],
        k: 3,
        initial_floor: None,
        filters,
        collapse: false,
    }
}

fn seed_rows(shard: u32, version: &[u8], rows: &[(u64, f32, &[u8])]) -> ShardDone {
    let hits = rows
        .iter()
        .map(|&(vector_id, score, key)| ScoredHit {
            vector_id,
            score,
            identity: Some(identity(key)),
            ..Default::default()
        })
        .collect();
    let done = SearchShardDone {
        hits,
        rows_version: version.to_vec(),
        ..Default::default()
    };
    (shard, 0.0, done)
}

/// A seed of k = 3 that found doc-0 on shard 0 and doc-a and doc-b on shard
/// 1's primary, so its cap sits just under doc-b.
fn seed() -> Seed {
    let replies = vec![
        seed_rows(0, b"rows-0", &[(1, 0.85, b"doc-0")]),
        seed_rows(1, b"rows-1", &[(7, 0.90, b"doc-a"), (8, 0.80, b"doc-b")]),
    ];
    Seed::for_tests(Some(CAP), replies)
}

/// Collect a run under the cap whose shard 1 fails over before its primary
/// sends anything, and of which the streams then send `deliveries`.
async fn seeded_and_failed_over<'a>(
    coordinator: &CoordinatorServiceImpl,
    filters: &'a RequestFilters,
    deliveries: Vec<(CopyTag, Result<StreamSearchResponse, Status>)>,
) -> StreamRun<'a> {
    let (mut run, shards) = two_shard_run(seeded_query(filters));
    run.fanout.answer_with_replica(1);
    run.set_rows_aside(1, &Status::unavailable("primary went away"));
    for (tag, reply) in deliveries {
        shards.replies.send((tag, reply.map(Some))).await.unwrap();
    }
    run.collect(coordinator).await.unwrap();
    run
}

/// A certified scan of the rows `version` names.
fn scanned(version: &[u8], emitted: u64) -> StreamSearchResponse {
    let mut scan = certified_scan(emitted);
    match &mut scan.payload {
        Some(stream_search_response::Payload::Summary(summary)) => {
            summary.rows_version = version.to_vec();
        }
        _ => unreachable!("a certified scan is a summary"),
    }
    scan
}

fn ids(result: &StreamRunResult) -> Vec<(u64, Vec<u8>)> {
    result
        .hits
        .iter()
        .map(|hit| (hit.vector_id, hit.identity.clone().unwrap().document_key))
        .collect()
}

#[tokio::test]
async fn a_failed_over_shards_seed_rows_give_way_to_its_replicas() {
    let coordinator = scoped(true);
    let filters = seeded_filters(CAP);
    let deliveries = vec![
        (REPLICA_OF_1, Ok(one_row(70, 0.90, b"doc-a"))),
        (REPLICA_OF_1, Ok(one_row(80, 0.80, b"doc-b"))),
        (REPLICA_OF_1, Ok(scanned(b"rows-of-the-replica", 2))),
        (PRIMARY_OF_0, Ok(scanned(b"rows-0", 0))),
    ];
    let mut run = seeded_and_failed_over(&coordinator, &filters, deliveries).await;
    let part = run.join(seed()).unwrap();
    let part = part.expect("three rows at or over the cap prove it");
    let mut result = run.finish(&coordinator).await.unwrap();
    part.complete(&mut result);
    assert_eq!(result.seeded_cap, Some(CAP));
    assert_eq!(
        ids(&result),
        vec![
            (70, b"doc-a".to_vec()),
            (1, b"doc-0".to_vec()),
            (80, b"doc-b".to_vec()),
        ],
        "each document once: shard 1's under the replica's ids, shard 0's seed row once"
    );
    let outcome = coordinator.request_outcome().unwrap();
    let reasons: Vec<_> = outcome.issues.iter().map(|issue| issue.reason).collect();
    assert_eq!(reasons, vec![QueryIssueReason::ReplicaFailover as i32]);
}

#[tokio::test]
async fn a_replica_that_failed_after_sending_leaves_the_cap_unproven() {
    let coordinator = scoped(true);
    let filters = seeded_filters(CAP);
    let deliveries = vec![
        (REPLICA_OF_1, Ok(one_row(70, 0.90, b"doc-a"))),
        (REPLICA_OF_1, Err(Status::unavailable("replica went away"))),
        (PRIMARY_OF_0, Ok(scanned(b"rows-0", 0))),
    ];
    let mut run = seeded_and_failed_over(&coordinator, &filters, deliveries).await;
    // doc-a and doc-0: what shard 0 pruned under the cap may be the third.
    assert!(run.join(seed()).unwrap().is_none());
}

#[tokio::test]
async fn a_replica_whose_walk_misses_a_seed_row_leaves_the_cap_unproven() {
    let coordinator = scoped(true);
    let filters = seeded_filters(CAP);
    let deliveries = vec![
        (REPLICA_OF_1, Ok(one_row(70, 0.90, b"doc-a"))),
        (REPLICA_OF_1, Ok(scanned(b"rows-of-the-replica", 1))),
        (PRIMARY_OF_0, Ok(scanned(b"rows-0", 0))),
    ];
    let mut run = seeded_and_failed_over(&coordinator, &filters, deliveries).await;
    assert!(run.join(seed()).unwrap().is_none());
}

/// Rows set aside with a failed copy had raised a shared floor over the cap;
/// rows that only reach the cap do not prove what that floor pruned.
#[tokio::test]
async fn rows_have_to_reach_the_highest_floor_the_run_shared() {
    let coordinator = scoped(true);
    let filters = seeded_filters(CAP);
    let deliveries = vec![
        (REPLICA_OF_1, Ok(one_row(70, 0.90, b"doc-a"))),
        (REPLICA_OF_1, Ok(one_row(80, 0.80, b"doc-b"))),
        (REPLICA_OF_1, Ok(scanned(b"rows-of-the-replica", 2))),
        (PRIMARY_OF_0, Ok(scanned(b"rows-0", 0))),
    ];
    let mut run = seeded_and_failed_over(&coordinator, &filters, deliveries).await;
    run.completion.floors_sent = 1;
    run.completion.last_floor = 0.82;
    assert!(run.join(seed()).unwrap().is_none());
}

/// A shard scanned on the replica that answered its seed fails over to its
/// primary. When that fails too, each error is told as its own copy's.
#[tokio::test]
async fn a_replica_scanned_first_and_its_primary_are_told_of_by_their_own_errors() {
    let coordinator = scoped(true);
    let filters = seeded_filters(CAP);
    let (mut run, shards) = two_shard_run(seeded_query(&filters));
    run.completion.by_replica[1] = true;
    run.fanout.answer_with_replica(1);
    run.set_rows_aside(1, &Status::unavailable("the replica is away"));
    let primary = Err(Status::unavailable("the primary is away"));
    shards.replies.send((REPLICA_OF_1, primary)).await.unwrap();
    let whole = Ok(Some(certified_scan(0)));
    shards.replies.send((PRIMARY_OF_0, whole)).await.unwrap();
    run.collect(&coordinator).await.unwrap();
    run.finish(&coordinator).await.unwrap();
    let outcome = coordinator.request_outcome().unwrap();
    let [issue] = outcome.issues.as_slice() else {
        panic!("{:?}", outcome.issues);
    };
    let (primary, replica) = issue.detail.split_once("replica failed").unwrap();
    assert!(primary.contains("primary failed"), "{}", issue.detail);
    assert!(primary.contains("the primary is away"), "{}", issue.detail);
    assert!(replica.contains("the replica is away"), "{}", issue.detail);
}
