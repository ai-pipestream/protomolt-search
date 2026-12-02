//! What a shard the query went on without still delivers once the identity
//! exchange has begun. The clock is paused: time passes only when every
//! task waits, so the shard timeout is what ends the late shard's scan.

use super::*;
use crate::pb::{StreamIdentities, StreamIdentity, StreamIdentityLimits, StreamIdentityReady};

fn scan_of_one_row() -> StreamSearchSummary {
    match certified_scan(1).payload {
        Some(stream_search_response::Payload::Summary(scan)) => scan,
        _ => unreachable!("a certified scan is a summary"),
    }
}

/// Shard B, asked for identities. Before its own answer it delivers what
/// shard A, left out at the shard timeout, still had on its way: a row, a
/// failure, and the close of its stream.
async fn answer_after_the_late_shard(
    mut requests: mpsc::Receiver<StreamSearchRequest>,
    replies: ShardReplies,
) {
    let asked = loop {
        let request = requests.recv().await.expect("the query asks shard B");
        if let Some(stream_search_request::Payload::ResolveIdentities(asked)) = request.payload {
            break asked;
        }
    };
    let late = [
        Ok(Some(one_row(8, 0.5, b"doc-8"))),
        Err(Status::unavailable("reset")),
        Ok(None),
    ];
    for delivery in late {
        replies.send((0, delivery)).await.unwrap();
    }
    let row = |id: &u64| StreamIdentity {
        vector_id: *id,
        identity: Some(identity(b"doc-9")),
        rerank_candidate: None,
    };
    let found = stream_search_response::Payload::Identities(StreamIdentities {
        rows: asked.vector_ids.iter().map(row).collect(),
    });
    let found = StreamSearchResponse {
        payload: Some(found),
    };
    replies.send((1, Ok(Some(found)))).await.unwrap();
    let done = certified_scan(1);
    replies.send((1, Ok(Some(done)))).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_shard_left_out_at_the_shard_timeout_cannot_break_the_identity_exchange() {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let query = StreamQuery {
        request_id: "late",
        vector: &[1.0],
        k: 2,
        initial_floor: None,
        filters: &filters,
        collapse: false,
    };
    let (mut run, mut shards) = two_shard_run(query);
    run.identity_limits = Some(StreamIdentityLimits {
        max_rows: 8,
        max_response_bytes: 4096,
        timeout_ms: 1_000,
    });
    let shard_b = shards.requests.remove(1);
    let shard_b = tokio::spawn(answer_after_the_late_shard(shard_b, shards.replies.clone()));
    let ready = stream_search_response::Payload::IdentityReady(StreamIdentityReady {
        scan: Some(scan_of_one_row()),
        range: None,
    });
    let ready = StreamSearchResponse {
        payload: Some(ready),
    };
    let scanned = [
        (0, one_row(7, 0.95, b"doc-7")),
        (1, one_row(9, 0.90, b"doc-9")),
        (1, ready),
    ];
    for (shard, delivery) in scanned {
        let delivery = (shard, Ok(Some(delivery)));
        shards.replies.send(delivery).await.unwrap();
    }
    let started = tokio::time::Instant::now();
    run.collect(&coordinator)
        .await
        .expect("the request accepts a partial answer");
    assert_eq!(started.elapsed(), SHARD_TIMEOUT, "shard A timed out");
    let result = run.finish(&coordinator).await;
    shard_b.await.unwrap();
    let result = result.expect("nothing shard A still sends counts");
    let rows: Vec<u64> = result.hits.iter().map(|hit| hit.vector_id).collect();
    assert_eq!(
        rows,
        vec![7, 9],
        "shard A's row stays, shard B's is resolved"
    );
    let outcome = coordinator.request_outcome().unwrap();
    assert_eq!(outcome.status, QueryStatus::Warn);
    let lost: Vec<_> = outcome.issues.iter().map(|i| (i.reason, i.shard)).collect();
    let timed_out = QueryIssueReason::ShardTimeout as i32;
    assert_eq!(lost, vec![(timed_out, Some(0))]);
}

#[tokio::test(start_paused = true)]
async fn a_failure_read_at_the_shard_timeout_leaves_a_shard_still_scanning_marked_late() {
    use QueryIssueReason::{ShardTimeout, ShardUnavailable};
    let coordinator = scoped(false);
    let filters = RequestFilters::default();
    let query = StreamQuery {
        request_id: "late-and-failed",
        vector: &[1.0],
        k: 1,
        initial_floor: None,
        filters: &filters,
        collapse: false,
    };
    let (mut run, shards) = two_shard_run(query);
    let collect = run.collect(&coordinator);
    tokio::pin!(collect);
    tokio::select! {
        biased;
        _ = &mut collect => panic!("no shard has answered yet"),
        () = std::future::ready(()) => {}
    }
    // Shard B's failure is in the lane when the shard timeout passes, and
    // the query runs again only after it has. Shard A has said nothing.
    let away = (1, Err(Status::unavailable("away")));
    shards.replies.try_send(away).unwrap();
    tokio::time::sleep(SHARD_TIMEOUT + Duration::from_millis(1)).await;
    let error = collect.await.expect_err("a strict request");
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(error.message().starts_with("shard 1 failed: "), "{error}");
    let standing = [SHARD_A, SHARD_B].map(|shard| coordinator.health.standing(shard));
    assert_eq!(standing, [Some(ShardTimeout), Some(ShardUnavailable)]);
}

#[tokio::test(start_paused = true)]
async fn a_shard_that_fails_on_its_stream_is_marked_when_it_is_left_out() {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let query = StreamQuery {
        request_id: "left-out",
        vector: &[1.0],
        k: 1,
        initial_floor: None,
        filters: &filters,
        collapse: false,
    };
    let (mut run, shards) = two_shard_run(query);
    let away = (0, Err(Status::unavailable("away")));
    shards.replies.send(away).await.unwrap();
    let done = (1, Ok(Some(certified_scan(0))));
    shards.replies.send(done).await.unwrap();
    run.collect(&coordinator)
        .await
        .expect("the request accepts a partial answer");
    // The request is told which shards it went on without only when the
    // run finishes, and a later stage may fail the query before that.
    let outcome = coordinator.request_outcome().unwrap();
    assert!(outcome.issues.is_empty(), "{:?}", outcome.issues);
    let standing = coordinator.health.standing(SHARD_A);
    assert_eq!(standing, Some(QueryIssueReason::ShardUnavailable));
}
