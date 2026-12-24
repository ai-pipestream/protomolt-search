//! A copy that was stopped never speaks for the copy that replaced it.
//!
//! Shard 1's replica races its slow primary, the primary wins with a row
//! and is then lost, and the shard fails over to a fresh replica stream.
//! The stopped racer had queued a message before it was stopped; it stays
//! in the merged lane and arrives after the failover. It must not count as
//! the fresh replica's: a row would enter the answer twice and end the wait
//! on the primary's rows set aside, and a summary would certify a stream
//! that never finished.

use super::*;

fn query(filters: &RequestFilters) -> StreamQuery<'_> {
    StreamQuery {
        request_id: "stale-copy",
        vector: &[1.0],
        k: 3,
        initial_floor: None,
        filters,
        collapse: false,
    }
}

/// The racer is opened, the primary wins with one row, then fails and the
/// shard fails over as `StreamRun::fail_over` does. Returns the stopped
/// racer's tag and the fresh replica's.
async fn primary_won_then_failed_over(
    run: &mut StreamRun<'_>,
    shards: &Shards,
    coordinator: &CoordinatorServiceImpl,
) -> (CopyTag, CopyTag) {
    let (racer, _asked) = run.fanout.race_stand_in(1);
    shards
        .replies
        .send((CopyTag::primary(1), Ok(Some(one_row(7, 0.90, b"doc-a")))))
        .await
        .unwrap();
    let delivery = run.fanout.next_delivery().await.unwrap();
    run.inbound(coordinator, delivery).unwrap();
    assert!(!run.fanout.racing(1), "the primary's row decided the race");
    let fresh = run.fanout.answer_with_replica(1);
    run.set_primary_aside(1, &Status::unavailable("primary went away"));
    assert_ne!(racer, fresh);
    (racer, fresh)
}

/// The stopped racer's leftover reaches the lane, and the fan-out drops it
/// there: the collector is handed nothing.
async fn leave_over(
    run: &mut StreamRun<'_>,
    shards: &Shards,
    racer: CopyTag,
    message: StreamSearchResponse,
) {
    let leftover = (racer, Ok(Some(message)));
    shards.replies.send(leftover).await.unwrap();
    assert_eq!(run.fanout.queued(), 1);
    assert!(run.fanout.queued_delivery().is_none());
    assert_eq!(run.fanout.queued(), 0);
}

fn ids(result: &StreamRunResult) -> Vec<(u64, Vec<u8>)> {
    result
        .hits
        .iter()
        .map(|hit| (hit.vector_id, hit.identity.clone().unwrap().document_key))
        .collect()
}

#[tokio::test]
async fn a_stopped_racers_leftover_row_is_not_taken_for_the_fresh_replicas() {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let (mut run, shards) = two_shard_run(query(&filters));
    let (racer, fresh) = primary_won_then_failed_over(&mut run, &shards, &coordinator).await;
    leave_over(&mut run, &shards, racer, one_row(70, 0.90, b"doc-a")).await;
    assert!(
        run.completion.stashed[1].is_some(),
        "a leftover does not end the wait on the primary's rows"
    );
    for (tag, reply) in [
        (fresh, one_row(71, 0.90, b"doc-a")),
        (fresh, certified_scan(1)),
        (CopyTag::primary(0), one_row(1, 0.85, b"doc-0")),
        (CopyTag::primary(0), certified_scan(1)),
    ] {
        shards.replies.send((tag, Ok(Some(reply)))).await.unwrap();
    }
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!(
        ids(&result),
        vec![(71, b"doc-a".to_vec()), (1, b"doc-0".to_vec())],
        "doc-a once, under the fresh replica's id"
    );
}

#[tokio::test]
async fn a_stopped_racers_leftover_summary_certifies_nothing() {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let (mut run, shards) = two_shard_run(query(&filters));
    let (racer, fresh) = primary_won_then_failed_over(&mut run, &shards, &coordinator).await;
    let remaining = run.completion.remaining;
    leave_over(&mut run, &shards, racer, certified_scan(1)).await;
    assert!(run.completion.summaries[1].is_none(), "nothing certified");
    assert_eq!(run.completion.remaining, remaining);
    assert!(run.completion.stashed[1].is_some());
    // The fresh replica then fails before sending: the primary's row stays
    // and the shard is reported lost, not certified.
    for (tag, reply) in [
        (fresh, Err(Status::unavailable("replica went away"))),
        (CopyTag::primary(0), Ok(Some(certified_scan(0)))),
    ] {
        shards.replies.send((tag, reply)).await.unwrap();
    }
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!(ids(&result), vec![(7, b"doc-a".to_vec())]);
    let outcome = coordinator.request_outcome().unwrap();
    assert_eq!(outcome.status, QueryStatus::Warn);
    assert_eq!(outcome.coverage.shards_partial, 1);
}
