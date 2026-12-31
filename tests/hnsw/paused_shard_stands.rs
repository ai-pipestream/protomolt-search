//! A search that wants a complete answer, while one shard paused and then failed (its
//! first answer stands) and the copy of another shard fails a call after the scan.

use super::fixtures::dense_request;
use super::seeded_cap::identified_coordinator;
use super::widen_together::{far_query, shard};
use super::*;
use pipestream_search::pb::{
    search_query, BoostQuery, DenseExecutionMode, LexicalQuery, QueryIssueReason, SearchQuery,
};
use tonic::Code;

/// The shard whose first answer stands ended nothing, so it doesn't keep the search from
/// starting over on the other shard's good copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_shard_that_fails_does_not_keep_the_search_from_another_shards_copy() {
    let first = shard("stands", 0, None).await;
    let other_copy = shard("stands_copy", 0, None).await;
    let alone = shard("stands", 1, None).await;
    let words = LexicalQuery {
        text: "seeded".into(),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    let boost = BoostQuery {
        query: Some(SearchQuery {
            id: "words".into(),
            query: Some(search_query::Query::Lexical(words)),
        }),
        window: 20,
        base_weight: 1.0,
        boost_weight: 1.5,
    };
    let mut stood = 0;
    for q in 0..12 {
        let search = || async {
            let addrs = vec![first.addr.clone(), alone.addr.clone()];
            let coordinator = identified_coordinator(addrs)
                .with_stream_search(true)
                .with_replicas(vec![Some(other_copy.addr.clone()), None]);
            let mut request = dense_request(&far_query(q), 10, DenseExecutionMode::Balanced);
            request.allow_partial_results = Some(false);
            request.boosts = vec![boost.clone()];
            coordinator.query(Request::new(request)).await
        };
        alone.faults.pause_then_fail(Code::Unavailable);
        let paused = search().await.expect("the first answer stands");
        let paused = paused.into_inner();
        let skips = paused.dense_execution.iter().map(|it| it.widenings_skipped);
        if skips.sum::<u32>() == 0 {
            // No walk of the shard paused for this query.
            alone.faults.heal();
            continue;
        }
        // The answer is whole, and says whose wider walk was skipped.
        let named = paused.issues.iter().map(|it| (it.reason(), it.shard));
        let skipped = (QueryIssueReason::WideningSkipped, Some(1));
        assert_eq!(named.collect::<Vec<_>>(), [skipped], "query {q}");
        assert_eq!(
            paused.status,
            pipestream_search::pb::QueryStatus::Warn as i32
        );
        first.faults.refuse("Bm25Rescore", Code::Unavailable);
        let answer = search().await;
        first.faults.heal();
        alone.faults.heal();
        let answer = answer.unwrap_or_else(|error| panic!("query {q}: {error}"));
        let answer = answer.into_inner();
        let coverage = answer.coverage.unwrap();
        assert_eq!(coverage.shards_complete, 2, "query {q}");
        let reasons = answer.issues.iter().map(|it| (it.reason(), it.shard));
        let started_over = (QueryIssueReason::StartedOver, Some(0));
        assert!(reasons.into_iter().any(|it| it == started_over), "{q}");
        let rows = |hits: &[pipestream_search::pb::QueryHit]| {
            let identities = hits.iter().map(|hit| hit.identity.clone());
            identities.collect::<Vec<_>>()
        };
        assert_eq!(rows(&answer.hits), rows(&paused.hits), "query {q}");
        stood += 1;
    }
    assert!(stood > 0, "no walk paused");
}
