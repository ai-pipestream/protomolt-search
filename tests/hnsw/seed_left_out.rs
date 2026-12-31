//! A replica was faster than its primary in the seed pass. An answer that has
//! nothing of that pass names the replica only when the replica gave rows to
//! the pass that ran again; one that keeps the seed names it for the seed.

use super::seeded_cap::{identified_coordinator, query_vector, seeded_request, IDENTIFIED};
use super::seeded_pass::{check_cap, check_whole, documents, local_only, search, TwoCopies};
use super::*;
use pipestream_search::coordinator::FanoutLimits;
use pipestream_search::pb::{
    DeleteDocumentsRequest, QueryIssueReason, QueryStage, QueryStatus, SearchResponse,
};
use std::time::Duration;
use tonic::Code;

/// Coordinators over both copies that ask the replica after 5 ms: one that takes one
/// answer of each shard, and one that streams. With the call that scans a shard after
/// the seed.
fn hurried(shards: &TwoCopies) -> [(&'static str, CoordinatorServiceImpl); 2] {
    let both = shards.both().with_limits(FanoutLimits {
        hedge_delay: Some(Duration::from_millis(5)),
        ..Default::default()
    });
    let streams = |on| both.clone().with_stream_search(on).with_stream_hnsw(on);
    [
        ("SearchShard", streams(false)),
        ("StreamSearch", streams(true)),
    ]
}

fn named(answer: &SearchResponse) -> Vec<(QueryIssueReason, QueryStage, Option<u32>)> {
    let named = answer.issues.iter();
    named
        .map(|issue| (issue.reason(), issue.stage(), issue.shard))
        .collect()
}

/// The replica is gone after the seed, and the primary answers alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_whose_seed_is_left_out_is_not_named() {
    let shards = TwoCopies::serve(IDENTIFIED).await;
    let only = identified_coordinator(vec![shards.first.clone(), shards.primary.clone()]);
    let (primary, replica) = (&shards.primary_faults, &shards.replica_faults);
    for (scans, coordinator) in hurried(&shards) {
        for q in 0..3 {
            let name = format!("{scans}, q{q}");
            let ask = seeded_request(&query_vector(q), Some(true));
            let want = search(&only, local_only(&ask)).await;
            primary.slow_start("SearchShard", Duration::from_millis(400));
            let answered = usize::from(scans == "SearchShard");
            replica.refuse_after(scans, answered, Code::Unavailable);
            let seeds = replica.calls("SearchShard");
            let answer = search(&coordinator, ask).await;
            assert!(replica.calls("SearchShard") > seeds, "{name}: the seed");
            primary.heal();
            replica.heal();
            check_whole(&name, &answer);
            check_cap(&name, &answer, true);
            assert_eq!(documents(&answer.hits), documents(&want.hits), "{name}");
            assert_eq!(named(&answer), [], "{name}");
            assert_eq!(answer.status(), QueryStatus::Success, "{name}");
        }
    }
}

/// The replica loses a row after it answered the seed. Its main answer names
/// the row it retired, so the seed's other rows still stand and the cap
/// stays; the answer names the replica for the seed it gave. A change that
/// numbers rows anew drops the cap instead (`seeded_changes`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_loses_a_row_after_its_seed_keeps_the_cap_and_is_named() {
    let shards = TwoCopies::serve(IDENTIFIED).await;
    let (primary, replica) = (&shards.primary_faults, &shards.replica_faults);
    for (row, (scans, coordinator)) in (0..).zip(hurried(&shards)) {
        let addr = shards.replica.clone();
        let one_less = async move {
            let mut client = NodeServiceClient::connect(addr).await.unwrap();
            let deleted = client.delete_documents(DeleteDocumentsRequest {
                doc_ids: vec![IDENTIFIED as u64 + row],
                ..Default::default()
            });
            assert_eq!(deleted.await.unwrap().into_inner().deleted, 1);
        };
        primary.slow_start("SearchShard", Duration::from_secs(20));
        replica.change_after(scans, usize::from(scans == "SearchShard"), one_less);
        let ask = seeded_request(&query_vector(row), Some(true));
        let answer = search(&coordinator, ask).await;
        primary.heal();
        assert!(replica.changed(), "{scans}");
        check_whole(scans, &answer);
        check_cap(scans, &answer, false);
        assert!(!answer.seeded_cap_lowered, "{scans}");
        let by_the_replica = QueryIssueReason::ReplicaAnswered;
        let want = [(by_the_replica, QueryStage::DenseSeed, Some(1))];
        assert_eq!(named(&answer), want, "{scans}");
        assert_eq!(answer.status(), QueryStatus::Warn, "{scans}");
    }
}
