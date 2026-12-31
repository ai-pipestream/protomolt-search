//! A failed-over shard is its own shard everywhere after the collection
//! loop too: in the identity exchange that resolves rerank candidates, and
//! in what the shard timeout marks late. Its replica delivers under its own
//! copy's tag, which only the fan-out reads (`copy_tag.rs`).

use super::*;
use crate::pb::{StreamIdentities, StreamIdentity, StreamIdentityLimits, StreamIdentityReady};

const PRIMARY_OF_0: CopyTag = CopyTag::first(0);
const PRIMARY_OF_1: CopyTag = CopyTag::first(1);
const REPLICA_OF_1: CopyTag = CopyTag::replica(1);

fn query(filters: &RequestFilters, k: u32) -> StreamQuery<'_> {
    StreamQuery {
        request_id: "failover-exchange",
        vector: &[1.0],
        k,
        initial_floor: None,
        filters,
        collect: Collect::Rows,
    }
}

/// Shard 1 fails over as `StreamRun::fail_over` does, before its primary
/// sent anything, without opening a real replica.
fn fail_over_shard_1(run: &mut StreamRun<'_>) {
    run.fanout.answer_with_replica(1);
    run.set_rows_aside(1, &Status::unavailable("primary went away"));
}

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

#[tokio::test(start_paused = true)]
async fn a_failed_over_shard_answers_the_identity_exchange_as_its_own_shard() {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let (mut run, shards) = two_shard_run_over(query(&filters, 2), 16);
    run.identity_limits = Some(StreamIdentityLimits {
        max_rows: 8,
        max_response_bytes: 4096,
        timeout_ms: 1_000,
    });
    fail_over_shard_1(&mut run);
    let deliveries = [
        (PRIMARY_OF_0, one_row(7, 0.95, b"doc-7")),
        (PRIMARY_OF_0, ready()),
        (REPLICA_OF_1, one_row(70, 0.90, b"doc-70")),
        (REPLICA_OF_1, ready()),
        // What the primary had queued no longer counts, in the exchange
        // as in the scan.
        (PRIMARY_OF_1, one_row(9, 0.99, b"doc-late")),
        (PRIMARY_OF_0, resolved(7, b"doc-7")),
        (PRIMARY_OF_0, certified_scan(1)),
        (PRIMARY_OF_1, resolved(9, b"doc-late")),
        (REPLICA_OF_1, resolved(70, b"doc-70")),
        (REPLICA_OF_1, certified_scan(1)),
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
    let result = run
        .finish(&coordinator)
        .await
        .expect("the replica answered the exchange");
    let rows: Vec<u64> = result.hits.iter().map(|hit| hit.vector_id).collect();
    assert_eq!(rows, vec![7, 70]);
}

#[tokio::test(start_paused = true)]
async fn a_failed_over_shard_whose_failure_ends_the_query_at_the_timeout_is_not_marked_late() {
    use QueryIssueReason::{ShardTimeout, ShardUnavailable};
    let coordinator = scoped(false);
    let filters = RequestFilters::default();
    let (mut run, shards) = two_shard_run(query(&filters, 1));
    in_the_request(&mut run, &coordinator);
    fail_over_shard_1(&mut run);
    let collect = run.collect(&coordinator);
    tokio::pin!(collect);
    tokio::select! {
        biased;
        _ = &mut collect => panic!("no shard has answered yet"),
        () = std::future::ready(()) => {}
    }
    // The replica's failure is in the lane when the shard timeout passes.
    // It ends the strict request; shard 0 had said nothing and is late.
    let away = (REPLICA_OF_1, Err(Status::unavailable("replica away")));
    shards.replies.try_send(away).unwrap();
    tokio::time::sleep(SHARD_TIMEOUT + Duration::from_millis(1)).await;
    let error = collect.await.expect_err("a strict request");
    assert!(error.message().starts_with("shard 1 failed: "), "{error}");
    let standing = [SHARD_A, SHARD_B].map(|shard| coordinator.health.standing(shard));
    assert_eq!(standing, [Some(ShardTimeout), Some(ShardUnavailable)]);
}
