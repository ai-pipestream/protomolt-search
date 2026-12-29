//! A shard whose replica raced its primary answers the identity exchange
//! that resolves rerank candidates as its own shard, from the copy that won
//! the race; what the other copy had queued counts nowhere.

use super::*;
use crate::pb::{StreamIdentities, StreamIdentity, StreamIdentityLimits, StreamIdentityReady};

const PRIMARY_OF_0: CopyTag = CopyTag::first(0);
const PRIMARY_OF_1: CopyTag = CopyTag::first(1);

fn ready() -> StreamSearchResponse {
    let scan = match certified_scan(1).payload {
        Some(stream_search_response::Payload::Summary(scan)) => scan,
        _ => unreachable!("a certified scan is a summary"),
    };
    StreamSearchResponse {
        payload: Some(stream_search_response::Payload::IdentityReady(
            StreamIdentityReady {
                scan: Some(scan),
                range: None,
            },
        )),
    }
}

fn resolved(id: u64, key: &[u8]) -> StreamSearchResponse {
    StreamSearchResponse {
        payload: Some(stream_search_response::Payload::Identities(
            StreamIdentities {
                rows: vec![StreamIdentity {
                    vector_id: id,
                    identity: Some(identity(key)),
                    rerank_candidate: None,
                }],
            },
        )),
    }
}

/// Shard 1's replica races its primary and `winner` sends first; the loser
/// then delivers a row and an identity it had queued. Returns the ids of
/// the answer.
async fn race_then_exchange(replica_wins: bool) -> Vec<u64> {
    let (ids, _, _) = race_then_exchange_told(replica_wins).await;
    ids
}

/// What a copy was asked once its race was decided.
fn told(requests: &mut mpsc::Receiver<StreamSearchRequest>) -> Vec<&'static str> {
    let mut told = Vec::new();
    while let Ok(request) = requests.try_recv() {
        told.push(match request.payload {
            Some(stream_search_request::Payload::ResolveIdentities(_)) => "resolve",
            Some(stream_search_request::Payload::Stop(_)) => "stop",
            _ => continue,
        });
    }
    told
}

/// [`race_then_exchange`] with what the winner and the loser were asked.
async fn race_then_exchange_told(
    replica_wins: bool,
) -> (Vec<u64>, Vec<&'static str>, Vec<&'static str>) {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let (mut run, mut shards) = two_shard_run_over(
        StreamQuery {
            request_id: "race-exchange",
            vector: &[1.0],
            k: 2,
            initial_floor: None,
            filters: &filters,
            collect: Collect::Rows,
        },
        16,
    );
    run.identity_limits = Some(StreamIdentityLimits {
        max_rows: 8,
        max_response_bytes: 4096,
        timeout_ms: 1_000,
    });
    let (racer, mut asked) = run.fanout.race_stand_in(1);
    let (winner, loser, id) = if replica_wins {
        (racer, PRIMARY_OF_1, 70)
    } else {
        (PRIMARY_OF_1, racer, 9)
    };
    let deliveries = [
        (winner, one_row(id, 0.90, b"doc-1")),
        (loser, one_row(99, 0.99, b"doc-late")),
        (PRIMARY_OF_0, one_row(7, 0.95, b"doc-7")),
        (PRIMARY_OF_0, ready()),
        (winner, ready()),
        (PRIMARY_OF_0, resolved(7, b"doc-7")),
        (PRIMARY_OF_0, certified_scan(1)),
        (loser, resolved(99, b"doc-late")),
        (winner, resolved(id, b"doc-1")),
        (winner, certified_scan(1)),
    ];
    for (tag, delivery) in deliveries {
        shards
            .replies
            .send((tag, Ok(Some(delivery))))
            .await
            .unwrap();
    }
    run.collect(&coordinator)
        .await
        .expect("both shards certified their scans");
    assert!(!run.fanout.racing(1), "the first message decided the race");
    let result = run
        .finish(&coordinator)
        .await
        .expect("the winner answered the exchange");
    let ids = result.hits.iter().map(|hit| hit.vector_id).collect();
    let (primary, replica) = (told(&mut shards.requests[1]), told(&mut asked));
    if replica_wins {
        (ids, replica, primary)
    } else {
        (ids, primary, replica)
    }
}

/// The copy that won is asked for its rows' candidates; the other is told
/// to stop and asked for nothing.
#[tokio::test(start_paused = true)]
async fn only_the_copy_that_won_the_race_is_asked_for_candidates() {
    for replica_wins in [true, false] {
        let (_, winner, loser) = race_then_exchange_told(replica_wins).await;
        assert_eq!(
            winner.first(),
            Some(&"resolve"),
            "replica_wins={replica_wins}"
        );
        assert_eq!(loser, vec!["stop"], "replica_wins={replica_wins}");
    }
}

/// A replica that closes its stream before it answers leaves the shard to
/// its primary.
#[tokio::test(start_paused = true)]
async fn a_replica_that_closes_in_the_race_leaves_the_shard_to_its_primary() {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let query = StreamQuery {
        request_id: "race-closed",
        vector: &[1.0],
        k: 2,
        initial_floor: None,
        filters: &filters,
        collect: Collect::Rows,
    };
    let (mut run, shards) = two_shard_run(query);
    let (racer, _asked) = run.fanout.race_stand_in(1);
    for (tag, delivery) in [
        (racer, None),
        (PRIMARY_OF_1, Some(one_row(9, 0.90, b"doc-9"))),
        (PRIMARY_OF_1, Some(certified_scan(1))),
        (PRIMARY_OF_0, Some(certified_scan(0))),
    ] {
        shards.replies.send((tag, Ok(delivery))).await.unwrap();
    }
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!(result.hits.len(), 1);
    assert_eq!(
        coordinator.request_outcome().unwrap().status,
        QueryStatus::Success
    );
}

#[tokio::test(start_paused = true)]
async fn a_replica_that_won_the_race_answers_the_identity_exchange_as_its_own_shard() {
    assert_eq!(race_then_exchange(true).await, vec![7, 70]);
}

#[tokio::test(start_paused = true)]
async fn a_primary_that_won_the_race_answers_the_identity_exchange_without_the_racers_rows() {
    assert_eq!(race_then_exchange(false).await, vec![7, 9]);
}

/// Seed rows of a primary that lost the race raised the cap the other shard
/// pruned under. The replica then breaks and the primary is asked again. An
/// answer left short without those rows says so, whether the primary answers
/// or not, although the rows set aside with the replica raised nothing.
#[tokio::test(start_paused = true)]
async fn seed_rows_dropped_in_a_race_are_told_of_after_the_primary_is_asked_again() {
    let pruned = QueryIssueReason::PrunedByDroppedRows as i32;
    let lost = QueryIssueReason::ShardUnavailable as i32;
    let away = Err(Status::unavailable("the primary went away"));
    for (reply, told) in [
        (Ok(Some(certified_scan(0))), vec![pruned]),
        (away, vec![lost, pruned]),
    ] {
        assert_eq!(asked_again_after_the_seed(reply).await, told);
    }
}

/// The issues of a seeded run whose replica won and broke, once the primary
/// asked again gave `reply`.
async fn asked_again_after_the_seed(
    reply: Result<Option<StreamSearchResponse>, Status>,
) -> Vec<i32> {
    let coordinator = scoped(true);
    let filters = RequestFilters {
        floor_prune_mode: crate::pb::FloorPruneMode::SeededCap,
        prune_floor: Some(0.5),
        ..Default::default()
    };
    let query = StreamQuery {
        request_id: "race-back",
        vector: &[1.0],
        k: 2,
        initial_floor: None,
        filters: &filters,
        collect: Collect::Rows,
    };
    let (mut run, shards) = two_shard_run(query);
    let hit = crate::pb::ScoredHit {
        vector_id: 9,
        score: 0.9,
        identity: Some(identity(b"doc-9")),
        ..Default::default()
    };
    let seed = crate::pb::SearchShardDone {
        hits: vec![hit],
        ..Default::default()
    };
    run.collector.seed(&[(1, 0.0, seed)]).unwrap();
    let (racer, _asked) = run.fanout.race_stand_in(1);
    let empty = StreamSearchResponse {
        payload: Some(stream_search_response::Payload::Batch(Default::default())),
    };
    shards.replies.send((racer, Ok(Some(empty)))).await.unwrap();
    let delivery = run.fanout.next_delivery().await.unwrap();
    run.inbound(&coordinator, delivery).unwrap();
    assert!(!run.fanout.racing(1), "the replica won");
    // As `StreamRun::fail_over` does once the replica breaks.
    let back = run.fanout.answer_with_replica(1);
    run.set_rows_aside(1, &Status::unavailable("the replica broke"));
    for (tag, reply) in [(back, reply), (PRIMARY_OF_0, Ok(Some(certified_scan(0))))] {
        shards.replies.send((tag, reply)).await.unwrap();
    }
    run.collect(&coordinator).await.unwrap();
    run.finish(&coordinator).await.unwrap();
    let outcome = coordinator.request_outcome().unwrap();
    outcome.issues.iter().map(|issue| issue.reason).collect()
}
