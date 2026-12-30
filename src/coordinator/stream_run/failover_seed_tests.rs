//! What joining a seed to a collected `SEEDED_CAP` run comes to. Every stream
//! opens at the seeded cap, and the seed's rows wait for the streams to end.
//! The ones a shard says went since stay out. A shard that failed over cannot
//! say: its seed rows were its primary's, under the primary's own ids.

use super::seeded::{Joined, SeedPart};
use super::*;
use crate::coordinator::vector_fanout::{Seed, ShardDone};
use crate::pb::{FloorPruneMode, RowsRetired, ScoredHit, SearchShardDone};

const PRIMARY_OF_0: CopyTag = CopyTag::first(0);
const PRIMARY_OF_1: CopyTag = CopyTag::first(1);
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
        collect: Collect::Rows,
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
    Seed::of_replies(Some(CAP), replies)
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

/// A certified scan that says which rows went since the seed, if it can.
fn scanned(retired: Option<Vec<u64>>, emitted: u64) -> StreamSearchResponse {
    let mut scan = certified_scan(emitted);
    match &mut scan.payload {
        Some(stream_search_response::Payload::Summary(summary)) => {
            summary.rows_retired = retired.map(|vector_ids| RowsRetired { vector_ids });
        }
        _ => unreachable!("a certified scan is a summary"),
    }
    scan
}

/// Run a seed whose shard 0 says `retired` of its rows and which `rows` of
/// the main pass join, no shard having failed.
async fn joined(rows: &[(u64, f32, &[u8])], retired: &[u64]) -> (Joined, Seed) {
    let coordinator = scoped(true);
    let filters = seeded_filters(CAP);
    let (mut run, shards) = two_shard_run(seeded_query(&filters));
    for &(id, score, key) in rows {
        let row = Ok(Some(one_row(id, score, key)));
        shards.replies.send((PRIMARY_OF_1, row)).await.unwrap();
    }
    for (tag, sent, retired) in [
        (PRIMARY_OF_0, 0, vec![]),
        (PRIMARY_OF_1, rows.len() as u64, retired.to_vec()),
    ] {
        let scan = Ok(Some(scanned(Some(retired), sent)));
        shards.replies.send((tag, scan)).await.unwrap();
    }
    run.collect(&coordinator).await.unwrap();
    let mut seed = seed();
    (run.join(&mut seed).unwrap(), seed)
}

#[tokio::test]
async fn a_row_that_went_between_the_passes_leaves_the_rest_of_the_seed() {
    // doc-c takes the place of doc-a.
    let (outcome, _) = joined(&[(9, 0.95, b"doc-c")], &[7]).await;
    assert!(matches!(outcome, Joined::Proven(_)));
}

#[tokio::test]
async fn too_few_rows_left_over_the_cap_ask_for_a_lower_one() {
    let (outcome, mut seed) = joined(&[], &[8]).await;
    assert!(matches!(outcome, Joined::Short));
    // doc-0 and doc-a are left.
    assert!(!seed.lower_cap(3));
    let (_, mut seed) = joined(&[], &[8]).await;
    assert!(seed.lower_cap(2));
    assert_eq!(seed.cap, Some(0.85_f32.next_down()));
}

#[tokio::test]
async fn a_shard_that_failed_over_does_not_account_for_the_seeds_rows() {
    let coordinator = scoped(true);
    let filters = seeded_filters(CAP);
    // The replica holds all the answer needs, under its own ids.
    let deliveries = vec![
        (REPLICA_OF_1, Ok(one_row(70, 0.90, b"doc-a"))),
        (REPLICA_OF_1, Ok(one_row(80, 0.80, b"doc-b"))),
        (REPLICA_OF_1, Ok(scanned(None, 2))),
        (PRIMARY_OF_0, Ok(scanned(Some(vec![]), 0))),
    ];
    let mut run = seeded_and_failed_over(&coordinator, &filters, deliveries).await;
    let outcome = run.join(&mut seed()).unwrap();
    assert!(matches!(outcome, Joined::Unaccounted));
}

/// Rows set aside with a failed copy can have raised a shared floor over the
/// cap; rows that only reach the cap do not prove what that floor pruned.
#[tokio::test]
async fn rows_have_to_reach_the_highest_floor_the_run_shared() {
    let coordinator = scoped(true);
    let filters = seeded_filters(CAP);
    for (floor, enough) in [(CAP, true), (0.82, false)] {
        let (mut run, shards) = two_shard_run(seeded_query(&filters));
        for tag in [PRIMARY_OF_0, PRIMARY_OF_1] {
            let scan = Ok(Some(scanned(Some(vec![]), 0)));
            shards.replies.send((tag, scan)).await.unwrap();
        }
        run.collect(&coordinator).await.unwrap();
        run.completion.floors_sent = 1;
        run.completion.last_floor = floor;
        let outcome = run.join(&mut seed()).unwrap();
        assert_eq!(matches!(outcome, Joined::Proven(_)), enough, "{floor}");
        assert_eq!(matches!(outcome, Joined::Short), !enough, "{floor}");
    }
}

/// A replica that races its primary's silent stream answers for the shard
/// alone once it wins, with a row or because the primary fails. The seed's
/// rows of that shard were the primary's, under the primary's own ids, and
/// the replica cannot account for them: none of them join the answer, and
/// the run is not proven under the cap.
#[tokio::test]
async fn a_replica_that_wins_a_race_leaves_no_seed_row_of_the_primary_beside_its_own() {
    for primary_fails in [false, true] {
        let coordinator = scoped(true);
        let filters = seeded_filters(CAP);
        let (mut run, shards) = super::two_shard_run_over(seeded_query(&filters), 16);
        let (racer, _asked) = run.fanout.race_stand_in(1);
        if primary_fails {
            let away = Err(Status::unavailable("primary went away"));
            shards.replies.send((PRIMARY_OF_1, away)).await.unwrap();
        }
        for (tag, reply) in [
            (racer, one_row(70, 0.90, b"doc-a")),
            (racer, one_row(80, 0.80, b"doc-b")),
            (racer, scanned(None, 2)),
            (PRIMARY_OF_0, scanned(Some(vec![]), 0)),
        ] {
            shards.replies.send((tag, Ok(Some(reply)))).await.unwrap();
        }
        run.collect(&coordinator).await.unwrap();
        let outcome = run.join(&mut seed()).unwrap();
        assert!(
            matches!(outcome, Joined::Unaccounted),
            "primary_fails={primary_fails}"
        );
        let result = run.finish(&coordinator).await.unwrap();
        let ids: Vec<u64> = result.hits.iter().map(|hit| hit.vector_id).collect();
        assert_eq!(ids, vec![70, 80], "primary_fails={primary_fails}");
    }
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

/// A row of the answer that no stream sent takes its rerank candidate from
/// the seed; a row a stream resolved keeps the stream's.
#[test]
fn a_seed_completes_the_rerank_candidates_of_its_rows() {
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
    let seed = Seed::of_replies(Some(0.5), vec![(0, 0.0, done)]);
    let mut result = StreamRunResult::empty();
    result.hits = vec![row(1, Some("stream 1")), row(2, None), row(3, None)];
    SeedPart::of(&seed, &filters).complete(&mut result);
    let text = |hit: &ScoredHit| hit.rerank_candidate.as_ref().map(|row| row.text.clone());
    let texts: Vec<_> = result.hits.iter().map(text).collect();
    assert_eq!(
        texts,
        [Some("stream 1".into()), Some("seed 2".into()), None]
    );
    assert_eq!(result.seeded_cap, Some(0.5));
}

/// A seed that found fewer than k rows measures no cap, so the rows have no
/// cap to prove. Shard 1's primary still raised the shared floor before it
/// broke, and the replica's walk under that floor missed doc-b: the answer
/// is short because of the dropped rows. Joining the seed then does not
/// stand on the run, which goes again as one without a seed would.
#[tokio::test]
async fn a_seed_without_a_cap_does_not_stand_on_a_run_left_short_by_dropped_rows() {
    let coordinator = scoped(true);
    let filters = RequestFilters {
        floor_prune_mode: FloorPruneMode::SeededCap,
        ..Default::default()
    };
    let (mut run, shards) = two_shard_run(seeded_query(&filters));
    for (tag, row) in [
        (PRIMARY_OF_1, one_row(7, 0.90, b"doc-a")),
        (PRIMARY_OF_1, one_row(8, 0.80, b"doc-b")),
        (PRIMARY_OF_0, one_row(1, 0.85, b"doc-0")),
    ] {
        shards.replies.send((tag, Ok(Some(row)))).await.unwrap();
        let delivery = run.fanout.next_delivery().await.unwrap();
        run.inbound(&coordinator, delivery).unwrap();
    }
    assert_eq!(run.completion.floors_sent, 1, "the primary's rows raised the floor");
    run.fanout.answer_with_replica(1);
    run.set_rows_aside(1, &Status::unavailable("primary went away"));
    for (tag, reply) in [
        (PRIMARY_OF_0, one_row(2, 0.50, b"doc-on-its-way")),
        (REPLICA_OF_1, one_row(70, 0.90, b"doc-a")),
        (REPLICA_OF_1, certified_scan(1)),
        (PRIMARY_OF_0, certified_scan(2)),
    ] {
        shards.replies.send((tag, Ok(Some(reply)))).await.unwrap();
    }
    run.collect(&coordinator).await.unwrap();
    let mut seed = Seed::of_replies(
        None,
        vec![seed_rows(0, b"rows-0", &[(1, 0.85, b"doc-0")])],
    );
    let joined = run.join(&mut seed).unwrap();
    assert!(matches!(joined, Joined::Unaccounted));
}
