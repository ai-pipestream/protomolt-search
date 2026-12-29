//! A shard that fails over during a `SEEDED_CAP` run. The seed pass's
//! rows are held before any stream opens, under the shard that found
//! them, and every stream opens at the seeded cap. A failed-over shard's
//! seed rows are set aside with its primary's: the replica, opening at
//! the cap, sends again every row of the shard that can still enter the
//! answer, under its own ids. The cap stays the run's.

use super::*;
use crate::coordinator::vector_fanout::ShardDone;
use crate::pb::{FloorPruneMode, ScoredHit, SearchShardDone};

const PRIMARY_OF_0: CopyTag = CopyTag::first(0);
const REPLICA_OF_1: CopyTag = CopyTag::replica(1);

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
        collect: Collect::Rows,
    }
}

fn seed_rows(shard: u32, rows: &[(u64, f32, &[u8])]) -> ShardDone {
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
        ..Default::default()
    };
    (shard, 0.0, done)
}

/// doc-0 on shard 0, doc-a and doc-b on shard 1.
fn found_by_the_primaries() -> [ShardDone; 2] {
    [
        seed_rows(0, &[(1, 0.85, b"doc-0")]),
        seed_rows(1, &[(7, 0.90, b"doc-a"), (8, 0.80, b"doc-b")]),
    ]
}

/// A seeded run of k = 3: the seed found doc-0 on shard 0 and doc-a and
/// doc-b on shard 1, so the cap sits just under doc-b. Shard 1's primary
/// then fails before its stream sends anything.
fn seeded_then_failed_over(filters: &RequestFilters) -> (StreamRun<'_>, Shards) {
    let (mut run, shards) = two_shard_run(seeded_query(filters));
    run.collector.seed(&found_by_the_primaries()).unwrap();
    run.fanout.answer_with_replica(1);
    run.set_rows_aside(1, &Status::unavailable("primary went away"));
    assert_eq!(run.completion.floors_sent, 0);
    (run, shards)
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
    let filters = seeded_filters(0.80_f32.next_down());
    let (mut run, shards) = seeded_then_failed_over(&filters);
    assert_eq!(run.seeded_cap(), filters.prune_floor);
    for (tag, reply) in [
        (REPLICA_OF_1, one_row(70, 0.90, b"doc-a")),
        (REPLICA_OF_1, one_row(80, 0.80, b"doc-b")),
        (REPLICA_OF_1, certified_scan(2)),
        (PRIMARY_OF_0, one_row(1, 0.85, b"doc-0")),
        (PRIMARY_OF_0, certified_scan(1)),
    ] {
        shards.replies.send((tag, Ok(Some(reply)))).await.unwrap();
    }
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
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
async fn seed_rows_dropped_with_a_replica_that_failed_after_sending_say_the_answer_may_be_short() {
    let coordinator = scoped(true);
    let filters = seeded_filters(0.80_f32.next_down());
    let (mut run, shards) = seeded_then_failed_over(&filters);
    // No floor was shared, but the cap the seed rows set pruned shard 0.
    for (tag, reply) in [
        (REPLICA_OF_1, Ok(Some(one_row(70, 0.90, b"doc-a")))),
        (REPLICA_OF_1, Err(Status::unavailable("replica went away"))),
        (PRIMARY_OF_0, Ok(Some(certified_scan(0)))),
    ] {
        shards.replies.send((tag, reply)).await.unwrap();
    }
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!(
        ids(&result),
        vec![(70, b"doc-a".to_vec()), (1, b"doc-0".to_vec())],
        "the replica's row and shard 0's seed row; doc-b went with the primary"
    );
    let reasons: Vec<_> = coordinator
        .request_outcome()
        .unwrap()
        .issues
        .iter()
        .map(|issue| (issue.reason, issue.shard))
        .collect();
    assert_eq!(
        reasons,
        vec![
            (QueryIssueReason::ShardUnavailable as i32, Some(1)),
            (QueryIssueReason::PrunedByDroppedRows as i32, Some(1)),
        ]
    );
}

#[tokio::test]
async fn a_replica_whose_walk_misses_a_seed_row_leaves_an_answer_that_says_it_is_short() {
    let coordinator = scoped(true);
    let filters = seeded_filters(0.80_f32.next_down());
    let (mut run, shards) = seeded_then_failed_over(&filters);
    // The replica finishes its scan without doc-b, which its primary's
    // seed walk had found and the cap was measured from.
    for (tag, reply) in [
        (REPLICA_OF_1, one_row(70, 0.90, b"doc-a")),
        (REPLICA_OF_1, certified_scan(1)),
        (PRIMARY_OF_0, certified_scan(0)),
    ] {
        shards.replies.send((tag, Ok(Some(reply)))).await.unwrap();
    }
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!(
        ids(&result),
        vec![(70, b"doc-a".to_vec()), (1, b"doc-0".to_vec())]
    );
    let outcome = coordinator.request_outcome().unwrap();
    let reasons: Vec<_> = outcome.issues.iter().map(|issue| issue.reason).collect();
    assert_eq!(
        reasons,
        vec![
            QueryIssueReason::ReplicaFailover as i32,
            QueryIssueReason::PrunedByDroppedRows as i32,
        ]
    );
}

/// The primary's seed rows, and a replica that races its silent stream.
/// Whether the replica wins with a row or because the primary fails, the
/// shard's rows are the replica's alone.
#[tokio::test]
async fn a_replica_that_wins_a_race_leaves_no_seed_row_of_the_primary_beside_its_own() {
    for primary_fails in [false, true] {
        let coordinator = scoped(true);
        let filters = seeded_filters(0.80_f32.next_down());
        let (mut run, shards) = two_shard_run_over(seeded_query(&filters), 16);
        run.collector.seed(&found_by_the_primaries()).unwrap();
        let (racer, _asked) = run.fanout.race_stand_in(1);
        if primary_fails {
            let away = Err(Status::unavailable("primary went away"));
            shards
                .replies
                .send((CopyTag::first(1), away))
                .await
                .unwrap();
        }
        for (tag, reply) in [
            (racer, one_row(70, 0.90, b"doc-a")),
            (racer, one_row(80, 0.80, b"doc-b")),
            (racer, certified_scan(2)),
            (PRIMARY_OF_0, certified_scan(0)),
        ] {
            shards.replies.send((tag, Ok(Some(reply)))).await.unwrap();
        }
        run.collect(&coordinator).await.unwrap();
        let result = run.finish(&coordinator).await.unwrap();
        assert_eq!(
            ids(&result),
            vec![
                (70, b"doc-a".to_vec()),
                (1, b"doc-0".to_vec()),
                (80, b"doc-b".to_vec()),
            ],
            "primary_fails={primary_fails}"
        );
        let outcome = coordinator.request_outcome().unwrap();
        let reasons: Vec<_> = outcome.issues.iter().map(|issue| issue.reason).collect();
        let failover = QueryIssueReason::ReplicaFailover as i32;
        let expected = if primary_fails {
            vec![failover]
        } else {
            vec![]
        };
        assert_eq!(reasons, expected, "primary_fails={primary_fails}");
    }
}

/// A shard scanned on the replica that answered its seed fails over to its
/// primary. When that fails too, each error is told as its own copy's.
#[tokio::test]
async fn a_replica_scanned_first_and_its_primary_are_told_of_by_their_own_errors() {
    let coordinator = scoped(true);
    let filters = seeded_filters(0.80_f32.next_down());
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

/// A row of the answer that no stream sent takes its rerank candidate from
/// the seed; a row a stream resolved keeps the stream's.
#[test]
fn a_seed_completes_the_rerank_candidates_of_its_rows() {
    use crate::coordinator::vector_fanout::Seed;
    let row = |vector_id, text: Option<&str>| ScoredHit {
        vector_id,
        rerank_candidate: text.map(|text| crate::pb::RerankCandidatePayload {
            text: text.into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let done = SearchShardDone {
        hits: vec![row(1, Some("seed 1")), row(2, Some("seed 2"))],
        ..Default::default()
    };
    let mut filters = seeded_filters(0.5);
    filters.include_rerank_candidate = true;
    let seeded = super::super::seeded::SeededStream {
        seed: Seed::of_replies(Some(0.5), vec![(0, 0.0, done)]),
        filters,
    };
    let mut result = StreamRunResult::empty();
    result.hits = vec![row(1, Some("stream 1")), row(2, None), row(3, None)];
    seeded.complete(&mut result);
    let text = |hit: &ScoredHit| hit.rerank_candidate.as_ref().map(|row| row.text.clone());
    let texts: Vec<_> = result.hits.iter().map(text).collect();
    assert_eq!(
        texts,
        [Some("stream 1".into()), Some("seed 2".into()), None]
    );
    assert_eq!(result.seeded_cap, Some(0.5));
}
