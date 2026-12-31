//! Both copies of a shard break off in a stream that still resolves rerank candidates.

use super::seeded_cap::{identified_coordinator, query_vector, seeded_request, IDENTIFIED};
use super::seeded_pass::{documents, local_only, search, TwoCopies};
use super::*;
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::pb::SearchRequest;
use tonic::Code;

/// With both copies broken the query leaves the shard out, or ends with an error that
/// names it when every shard is wanted, after each copy was asked once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_copies_that_break_while_candidates_are_resolved_cost_the_query_their_shard() {
    let shards = TwoCopies::serve(IDENTIFIED).await;
    let streaming = |coordinator: CoordinatorServiceImpl| {
        let coordinator = coordinator.with_stream_search(true);
        coordinator.with_stream_hnsw(true)
    };
    let both = streaming(shards.both());
    let faults = [&shards.primary_faults, &shards.replica_faults];
    for copy in faults {
        copy.rows_then_fail(Code::Unavailable);
    }
    let asked = || faults.map(|copy| copy.calls("StreamSearch"));
    let ask = |partial| SearchRequest {
        include_rerank_candidate: true,
        allow_partial_results: Some(partial),
        ..local_only(&seeded_request(&query_vector(6), Some(true)))
    };
    let answer = search(&both, ask(true)).await;
    assert_eq!(asked(), [1, 1]);
    let alone = streaming(identified_coordinator(vec![shards.first.clone()]));
    let want = search(&alone, ask(true)).await;
    assert_eq!(documents(&answer.hits), documents(&want.hits));
    assert_eq!(answer.coverage.unwrap().shards_missing, 1);
    let named = answer.issues.iter().all(|issue| issue.shard == Some(1));
    assert!(named, "{:?}", answer.issues);

    let error = both.search(Request::new(ask(false))).await.unwrap_err();
    assert!(error.message().contains("shard 1"), "{error}");
    assert_eq!(asked(), [2, 2]);
}
