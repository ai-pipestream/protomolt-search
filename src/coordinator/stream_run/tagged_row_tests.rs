//! Rows a walk found past its deterministic end, on a streamed fan-out that
//! loses a copy of a shard. No floor counted them, so they leave with the
//! copy that sent them.

use super::*;

const SHARD_0: CopyTag = CopyTag::primary(0);
const SHARD_1: CopyTag = CopyTag::primary(1);
const REPLICA_OF_1: CopyTag = CopyTag::replica(1);

fn bounded() -> RequestFilters {
    RequestFilters {
        max_opportunistic_hops: Some(4),
        ..Default::default()
    }
}

fn query(filters: &RequestFilters) -> StreamQuery<'_> {
    StreamQuery {
        request_id: "tagged",
        vector: &[1.0],
        k: 3,
        initial_floor: None,
        filters,
        collapse: false,
    }
}

fn ids(hits: &[ScoredHit]) -> Vec<u64> {
    hits.iter().map(|hit| hit.vector_id).collect()
}

fn tagged(row: StreamSearchResponse) -> StreamSearchResponse {
    let Some(stream_search_response::Payload::Batch(batch)) = row.payload else {
        panic!("a row batch");
    };
    StreamSearchResponse {
        payload: Some(stream_search_response::Payload::Batch(StreamSearchBatch {
            opportunistic: true,
            ..batch
        })),
    }
}

/// Shard A certifies one row and tags another; shard B sends one of each
/// and fails. B's untagged row stays, since a floor may have counted it;
/// its tagged row, which none did, goes with it.
#[tokio::test(start_paused = true)]
async fn a_lost_shards_opportunistic_rows_leave_the_answer() {
    let coordinator = scoped(true);
    let filters = bounded();
    let (mut run, shards) = two_shard_run(query(&filters));
    let gone = Status::unavailable("shard B went away");
    for reply in [
        (SHARD_0, Ok(Some(one_row(1, 0.9, b"a")))),
        (SHARD_0, Ok(Some(tagged(one_row(2, 0.8, b"a2"))))),
        (SHARD_1, Ok(Some(one_row(3, 0.7, b"b")))),
        (SHARD_1, Ok(Some(tagged(one_row(4, 0.6, b"b2"))))),
        (SHARD_0, Ok(Some(certified_scan(2)))),
        (SHARD_1, Err(gone)),
    ] {
        shards.replies.send(reply).await.unwrap();
    }
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!(ids(&result.hits), [1, 3]);
    assert_eq!(ids(&result.opportunistic), [2]);
    assert!(result.opportunistic[0].opportunistic);
    assert_eq!(result.opportunistic[0].identity, Some(identity(b"a2")));
}

#[tokio::test(start_paused = true)]
async fn opportunistic_rows_nobody_asked_for_fail_the_query() {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let (mut run, shards) = two_shard_run(query(&filters));
    let row = tagged(one_row(2, 0.8, b"a2"));
    shards.replies.send((SHARD_0, Ok(Some(row)))).await.unwrap();
    let refused = run.collect(&coordinator).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Internal);
    assert!(refused.message().contains("sent opportunistic rows"));
}

/// Shard 1's primary sends a row of each kind and fails. Its replica numbers
/// the same documents otherwise: were the primary's tagged row kept, its
/// document would be answered twice.
#[tokio::test(start_paused = true)]
async fn a_replica_that_takes_over_brings_its_own_opportunistic_rows() {
    let coordinator = scoped(true);
    let filters = bounded();
    let (mut run, shards) = two_shard_run(query(&filters));
    for row in [one_row(7, 0.9, b"doc-a"), tagged(one_row(8, 0.8, b"doc-b"))] {
        shards.replies.send((SHARD_1, Ok(Some(row)))).await.unwrap();
        let inbound = run.fanout.next_delivery().await.unwrap();
        run.inbound(&coordinator, inbound).unwrap();
    }
    run.fanout.answer_with_replica(1);
    run.set_rows_aside(1, &Status::unavailable("primary went away"));
    let StreamCollector::Rows(rows) = &run.collector else {
        panic!("rows are collected");
    };
    assert_eq!(rows.held_identity_bytes(), 0, "both rows' are given back");
    for reply in [
        (REPLICA_OF_1, Ok(Some(one_row(70, 0.9, b"doc-a")))),
        (REPLICA_OF_1, Ok(Some(tagged(one_row(80, 0.8, b"doc-b"))))),
        (REPLICA_OF_1, Ok(Some(certified_scan(2)))),
        (SHARD_0, Ok(Some(one_row(1, 0.7, b"doc-0")))),
        (SHARD_0, Ok(Some(certified_scan(1)))),
    ] {
        shards.replies.send(reply).await.unwrap();
    }
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!(ids(&result.hits), [70, 1]);
    assert_eq!(ids(&result.opportunistic), [80]);
}
