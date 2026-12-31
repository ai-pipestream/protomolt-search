//! What a streamed search does with a shard's deliveries and failures
//! around the shard timeout and the identity exchange: what still counts,
//! what is marked in the health record, and when. The clock is paused:
//! time passes only when every task waits, so the shard timeout is what
//! ends a late shard's scan.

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
        replies.send((CopyTag::first(0), delivery)).await.unwrap();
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
    replies
        .send((CopyTag::first(1), Ok(Some(found))))
        .await
        .unwrap();
    let done = certified_scan(1);
    replies
        .send((CopyTag::first(1), Ok(Some(done))))
        .await
        .unwrap();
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
        collect: Collect::Rows,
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
        let delivery = (CopyTag::first(shard), Ok(Some(delivery)));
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
        collect: Collect::Rows,
    };
    let (mut run, shards) = two_shard_run(query);
    in_the_request(&mut run, &coordinator);
    let collect = run.collect(&coordinator);
    tokio::pin!(collect);
    tokio::select! {
        biased;
        _ = &mut collect => panic!("no shard has answered yet"),
        () = std::future::ready(()) => {}
    }
    // Shard B's failure is in the lane when the shard timeout passes, and
    // the query runs again only after it has. Shard A has said nothing.
    let away = (CopyTag::first(1), Err(Status::unavailable("away")));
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
        collect: Collect::Rows,
    };
    let (mut run, shards) = two_shard_run(query);
    in_the_request(&mut run, &coordinator);
    let away = (CopyTag::first(0), Err(Status::unavailable("away")));
    shards.replies.send(away).await.unwrap();
    let done = (CopyTag::first(1), Ok(Some(certified_scan(0))));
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

#[tokio::test(start_paused = true)]
async fn a_shard_that_can_no_longer_be_asked_for_identities_is_named_and_marked() {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let query = StreamQuery {
        request_id: "gone",
        vector: &[1.0],
        k: 2,
        initial_floor: None,
        filters: &filters,
        collect: Collect::Rows,
    };
    let (mut run, mut shards) = two_shard_run(query);
    run.fanout.scope = coordinator.request_scope.clone();
    run.identity_limits = Some(StreamIdentityLimits {
        max_rows: 8,
        max_response_bytes: 4096,
        timeout_ms: 1_000,
    });
    let ready = stream_search_response::Payload::IdentityReady(StreamIdentityReady {
        scan: Some(scan_of_one_row()),
        range: None,
    });
    let ready = StreamSearchResponse {
        payload: Some(ready),
    };
    let scanned = [
        (0, one_row(7, 0.95, b"doc-7")),
        (0, ready.clone()),
        (1, one_row(9, 0.90, b"doc-9")),
        (1, ready),
    ];
    for (shard, delivery) in scanned {
        shards
            .replies
            .send((CopyTag::first(shard), Ok(Some(delivery))))
            .await
            .unwrap();
    }
    run.collect(&coordinator)
        .await
        .expect("both shards certified their scans");
    // Shard A's node is gone: it takes no request any more.
    drop(shards.requests.remove(0));
    let Err(error) = run.finish(&coordinator).await else {
        panic!("shard A cannot be asked");
    };
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(error.message().contains("shard 0"), "{error}");
    let standing = coordinator.health.standing(SHARD_A);
    assert_eq!(standing, Some(QueryIssueReason::ShardUnavailable));
}

#[tokio::test(start_paused = true)]
async fn a_shard_that_fails_after_certifying_its_scan_has_still_answered_in_full() {
    let coordinator = scoped(false);
    let filters = RequestFilters::default();
    let query = StreamQuery {
        request_id: "after",
        vector: &[1.0],
        k: 1,
        initial_floor: None,
        filters: &filters,
        collect: Collect::Rows,
    };
    let (mut run, shards) = two_shard_run(query);
    // Shard A's connection breaks once its scan is certified, while shard
    // B is still scanning.
    let deliveries = [
        (CopyTag::first(0), Ok(Some(certified_scan(0)))),
        (CopyTag::first(0), Err(Status::unavailable("reset"))),
        (CopyTag::first(1), Ok(Some(certified_scan(0)))),
    ];
    for delivery in deliveries {
        shards.replies.send(delivery).await.unwrap();
    }
    run.collect(&coordinator)
        .await
        .expect("shard A had given its whole answer");
    run.finish(&coordinator).await.expect("a strict request");
    let outcome = coordinator.request_outcome().unwrap();
    assert_eq!(outcome.status, QueryStatus::Success);
    assert!(outcome.issues.is_empty(), "{:?}", outcome.issues);
}

#[tokio::test(start_paused = true)]
async fn a_shard_that_fails_after_closing_its_identity_exchange_has_answered_in_full() {
    let coordinator = scoped(false);
    let filters = RequestFilters::default();
    let query = StreamQuery {
        request_id: "exchanged",
        vector: &[1.0],
        k: 2,
        initial_floor: None,
        filters: &filters,
        collect: Collect::Rows,
    };
    let (mut run, shards) = two_shard_run_over(query, 16);
    run.fanout.scope = coordinator.request_scope.clone();
    run.identity_limits = Some(StreamIdentityLimits {
        max_rows: 8,
        max_response_bytes: 4096,
        timeout_ms: 1_000,
    });
    let ready = stream_search_response::Payload::IdentityReady(StreamIdentityReady {
        scan: Some(scan_of_one_row()),
        range: None,
    });
    let ready = StreamSearchResponse {
        payload: Some(ready),
    };
    let resolved = |id: u64, key: &[u8]| StreamSearchResponse {
        payload: Some(stream_search_response::Payload::Identities(
            StreamIdentities {
                rows: vec![StreamIdentity {
                    vector_id: id,
                    identity: Some(identity(key)),
                    rerank_candidate: None,
                }],
            },
        )),
    };
    // Shard A's connection breaks once it has closed the exchange, while
    // shard B is still answering it.
    let deliveries = [
        (CopyTag::first(0), Ok(Some(one_row(7, 0.95, b"doc-7")))),
        (CopyTag::first(0), Ok(Some(ready.clone()))),
        (CopyTag::first(1), Ok(Some(one_row(9, 0.90, b"doc-9")))),
        (CopyTag::first(1), Ok(Some(ready))),
        (CopyTag::first(0), Ok(Some(resolved(7, b"doc-7")))),
        (CopyTag::first(0), Ok(Some(certified_scan(1)))),
        (CopyTag::first(0), Err(Status::unavailable("reset"))),
        (CopyTag::first(1), Ok(Some(resolved(9, b"doc-9")))),
        (CopyTag::first(1), Ok(Some(certified_scan(1)))),
    ];
    for delivery in deliveries {
        shards.replies.send(delivery).await.unwrap();
    }
    run.collect(&coordinator)
        .await
        .expect("both shards certified their scans");
    let Ok(result) = run.finish(&coordinator).await else {
        panic!("shard A had given its whole answer");
    };
    let rows: Vec<u64> = result.hits.iter().map(|hit| hit.vector_id).collect();
    assert_eq!(rows, vec![7, 9]);
    let outcome = coordinator.request_outcome().unwrap();
    assert_eq!(outcome.status, QueryStatus::Success);
    assert!(outcome.issues.is_empty(), "{:?}", outcome.issues);
    assert_eq!(coordinator.health.standing(SHARD_A), None);
}

#[tokio::test(start_paused = true)]
async fn a_shard_that_breaks_its_stream_after_certifying_its_scan_fails_the_query() {
    let filters = RequestFilters::default();
    let query = StreamQuery {
        request_id: "broken",
        vector: &[1.0],
        k: 1,
        initial_floor: None,
        filters: &filters,
        collect: Collect::Rows,
    };
    // A read receipt after the certificate, and a second certificate: the
    // shard breaks the protocol, and even a lenient request fails.
    let receipt = Status::failed_precondition("read receipt after the certificate");
    let breaks = [
        (Err(receipt), tonic::Code::FailedPrecondition),
        (Ok(Some(certified_scan(0))), tonic::Code::Internal),
    ];
    for (after, code) in breaks {
        let coordinator = scoped(true);
        let (mut run, shards) = two_shard_run(query);
        let deliveries = [
            (CopyTag::first(0), Ok(Some(certified_scan(0)))),
            (CopyTag::first(0), after),
            (CopyTag::first(1), Ok(Some(certified_scan(0)))),
        ];
        for delivery in deliveries {
            shards.replies.send(delivery).await.unwrap();
        }
        let error = run.collect(&coordinator).await;
        let error = error.expect_err("shard A broke its stream");
        assert_eq!(error.code(), code, "{error}");
    }
}
