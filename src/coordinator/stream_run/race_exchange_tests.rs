//! A shard whose replica raced its primary answers the identity exchange
//! that resolves rerank candidates as its own shard, from the copy that won
//! the race; what the other copy had queued counts nowhere.

use super::*;
use crate::pb::{StreamIdentities, StreamIdentity, StreamIdentityLimits, StreamIdentityReady};

const PRIMARY_OF_0: CopyTag = CopyTag::primary(0);
const PRIMARY_OF_1: CopyTag = CopyTag::primary(1);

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
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let (mut run, shards) = two_shard_run_over(
        StreamQuery {
            request_id: "race-exchange",
            vector: &[1.0],
            k: 2,
            initial_floor: None,
            filters: &filters,
            collapse: false,
        },
        16,
    );
    run.identity_limits = Some(StreamIdentityLimits {
        max_rows: 8,
        max_response_bytes: 4096,
        timeout_ms: 1_000,
    });
    let (racer, _asked) = run.fanout.race_stand_in(1);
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
    result.hits.iter().map(|hit| hit.vector_id).collect()
}

#[tokio::test(start_paused = true)]
async fn a_replica_that_won_the_race_answers_the_identity_exchange_as_its_own_shard() {
    assert_eq!(race_then_exchange(true).await, vec![7, 70]);
}

#[tokio::test(start_paused = true)]
async fn a_primary_that_won_the_race_answers_the_identity_exchange_without_the_racers_rows() {
    assert_eq!(race_then_exchange(false).await, vec![7, 9]);
}
