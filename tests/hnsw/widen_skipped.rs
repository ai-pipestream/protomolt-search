//! What a whole search says when a shard skipped its wider walk: a warning
//! that names the shard, directly and through a relay, also to a search
//! that takes no partial answer.

use super::*;
use pipestream_search::pb::QueryIssueReason;
use tonic::Code;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_says_which_shard_skipped_its_wider_walk_also_through_a_relay() {
    let mut shards = Vec::new();
    for at in 0..3 {
        shards.push(shard("skipped", at, None).await);
    }
    let addrs: Vec<String> = shards.iter().map(|it| it.addr.clone()).collect();
    let direct = identified_coordinator(addrs.clone()).with_stream_search(true);
    let behind = vec![addrs[0].clone(), relay(addrs[1..].to_vec()).await];
    let relayed = identified_coordinator(behind).with_stream_search(true);
    let mut warned = [0; 2];
    for q in 0..12 {
        // The last shard fails once it has paused. Behind the relay it is
        // the relay's, which the coordinator knows as its shard 1.
        for (way, (coordinator, named)) in [(&direct, 2), (&relayed, 1)].into_iter().enumerate() {
            for strict in [false, true] {
                let case = format!("q{q}, way {way}, strict={strict}");
                let ask = SearchRequest {
                    allow_partial_results: Some(!strict),
                    ..ask(q, K)
                };
                let whole = search(coordinator, ask.clone()).await;
                assert_eq!(whole.status, QueryStatus::Success as i32, "{case}");
                assert_eq!(whole.widenings_skipped, 0, "{case}");
                shards[2].faults.pause_then_fail(Code::Unavailable);
                let got = search(coordinator, ask).await;
                shards[2].faults.heal();
                let issues: Vec<_> = (got.issues.iter())
                    .map(|it| (it.reason(), it.shard))
                    .collect();
                let coverage = got.coverage.unwrap();
                let shards = (coverage.shards_complete, coverage.shards_missing);
                assert_eq!(shards, (3, 0), "{case}");
                assert_eq!(coverage.shards_partial, 0, "{case}");
                assert_eq!(got.hits.len(), K as usize, "{case}");
                if got.widenings_skipped == 0 {
                    // No walk of that shard paused for this query.
                    assert_eq!(got.status, QueryStatus::Success as i32, "{case}");
                    assert_eq!(issues, [], "{case}");
                    continue;
                }
                assert_eq!(got.status, QueryStatus::Warn as i32, "{case}");
                let skipped = (QueryIssueReason::WideningSkipped, Some(named));
                assert_eq!(issues, [skipped], "{case}");
                assert!(got.issues[0].detail.contains("could not go on"), "{case}");
                warned[way] += 1;
            }
        }
    }
    assert!(warned[0] > 0 && warned[1] > 0, "{warned:?}");
}
