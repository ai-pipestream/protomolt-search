//! Searches that set their own dense controls while a primary is down before
//! they start. The controls are checked against every shard first, and the
//! replica stands in for its primary there as in the search itself.

use super::seeded_cap::{identified_coordinator, query_vector, seeded_request, IDENTIFIED, K};
use super::seeded_pass::{check_whole, documents, local_only, search, TwoCopies};
use super::*;
use pipestream_search::pb::{QueryIssueReason, QueryStage, QueryStatus, SearchRequest};
use tonic::Code;

/// An address of the loopback host where nothing listens.
async fn nobody() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    format!("http://{}", listener.local_addr().unwrap())
}

/// The searches under test: seeded and local pruning, patience, and the
/// rows' rerank candidates.
fn asks(partial: bool) -> [(&'static str, SearchRequest); 4] {
    let seeded = seeded_request(&query_vector(6), Some(partial));
    let local = local_only(&seeded);
    let patient = SearchRequest {
        floor_prune: None,
        patience_saturation_ppm: Some(950_000),
        patience_hops: Some(1_000),
        ..local.clone()
    };
    let candidates = SearchRequest {
        include_rerank_candidate: true,
        ..local.clone()
    };
    [
        ("seeded", seeded),
        ("local", local),
        ("patience", patient),
        ("candidates", candidates),
    ]
}

/// With shard 1's primary refusing every call, or with nothing at its
/// address, every search gives the whole answer of the replica, and tells
/// of the failover once for each stage that met it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_primary_that_is_down_before_the_search_gives_way_to_its_replica() {
    let shards = TwoCopies::serve(IDENTIFIED).await;
    shards.primary_faults.take_down(Code::Unavailable);
    let gone = identified_coordinator(vec![shards.first.clone(), nobody().await])
        .with_replicas(vec![None, Some(shards.replica.clone())]);
    for (down, both) in [("refusing", shards.both()), ("gone", gone)] {
        for stream in [false, true] {
            let both = both
                .clone()
                .with_stream_search(stream)
                .with_stream_hnsw(true);
            let only = shards
                .replica_only()
                .with_stream_search(stream)
                .with_stream_hnsw(true);
            for partial in [false, true] {
                for (ask, request) in asks(partial) {
                    let name = format!("{down}, stream {stream}, partial {partial}, {ask}");
                    let want = search(&only, request.clone()).await;
                    assert_eq!(want.status, QueryStatus::Success as i32, "{name}");
                    let answer = both.search(Request::new(request)).await;
                    let answer = answer
                        .unwrap_or_else(|e| panic!("{name}: {e}"))
                        .into_inner();
                    check_whole(&name, &answer);
                    assert_eq!(documents(&answer.hits), documents(&want.hits), "{name}");
                    assert_eq!(answer.status, QueryStatus::Warn as i32, "{name}");
                    let mut stages = Vec::new();
                    for issue in &answer.issues {
                        let reason = issue.reason();
                        assert_eq!(reason, QueryIssueReason::ReplicaFailover, "{name}");
                        assert_eq!(issue.shard, Some(1), "{name}");
                        assert!(!stages.contains(&issue.stage()), "{name}: told twice");
                        stages.push(issue.stage());
                    }
                    assert!(stages.contains(&QueryStage::Admission), "{name}");
                }
            }
        }
    }
}

/// Without a copy that answers, a strict search fails with both copies'
/// errors, and one that takes a partial answer goes on with the other shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_with_both_copies_down_is_lost_at_the_check_of_the_controls() {
    let shards = TwoCopies::serve(IDENTIFIED).await;
    shards.primary_faults.take_down(Code::Unavailable);
    shards.replica_faults.take_down(Code::Unavailable);
    for stream in [false, true] {
        let both = shards
            .both()
            .with_stream_search(stream)
            .with_stream_hnsw(true);
        for (name, request) in asks(false) {
            let error = both.search(Request::new(request)).await.unwrap_err();
            assert_eq!(error.code(), Code::Unavailable, "{name}: {error}");
            assert!(error.message().contains("shard 1"), "{name}: {error}");
        }
        for (name, request) in asks(true) {
            let answer = search(&both, request).await;
            assert_eq!(answer.hits.len(), K as usize, "{name}");
            let issues: Vec<_> = answer
                .issues
                .iter()
                .map(|i| (i.reason(), i.stage()))
                .collect();
            let lost = (QueryIssueReason::ShardUnavailable, QueryStage::Admission);
            assert_eq!(issues, [lost], "{name}");
        }
    }
}
