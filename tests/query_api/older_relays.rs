//! A coordinator over relays from before they said what a first read lacks.

use super::behind_relays::{limited, Fails, Search, FAILS, SEARCHES};
use super::*;
use common::older_node::{serve_older_relay, Lacks};
use pipestream_search::relay::RelayService;
use tonic::Code;

/// A relay from before this answers a first read for all of its children or fails.
/// The search then goes on without the whole relay, or fails, and never gives the
/// rest of its rows without a word.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_relay_costs_the_answer_all_its_shards_and_the_answer_says_so() {
    let mut cells = tokio::task::JoinSet::new();
    for search in SEARCHES {
        for fails in [FAILS[0], FAILS[1]] {
            cells.spawn(over_an_older_relay(search, fails));
        }
    }
    cells.join_all().await;
}

async fn over_an_older_relay(search: Search, (how, fails): Fails) {
    let fleet = FaultyFleet::start().await;
    let relay = |shards: &[&String]| {
        let below = limited(fleet.coordinator_of(shards));
        serve_older_relay(RelayService::new(std::sync::Arc::new(below)), Lacks::Losses)
    };
    let all = relay(&[&fleet.shard_0, &fleet.primary]).await;
    let second = relay(&[&fleet.primary]).await;
    let over = |shards: &[&String]| limited(fleet.coordinator_of(shards)).with_bm25_stream(false);
    let case = format!("{search:?}, {how}");
    for warm in [false, true] {
        let over_all = over(&[&all]);
        let beside = over(&[&fleet.shard_0, &second]);
        if warm {
            for over in [&over_all, &beside] {
                search.ask(over, &fleet.qvec, true).await.expect(&case);
            }
        }
        fails(&fleet.faults);
        let (refused, answer) = tokio::join!(
            search.ask(&over_all, &fleet.qvec, true),
            search.ask(&beside, &fleet.qvec, true)
        );
        fleet.faults.heal();
        let codes = [Code::Unavailable, Code::DeadlineExceeded];
        // With remembered counts a cascade first scans, and what a scan lost an
        // older relay tells too.
        let scans_first = warm && matches!(search, Search::Cascade);
        let answers = match refused {
            Ok(told) if scans_first => vec![answer.expect(&case), told],
            refused => {
                let refused = refused.expect_err(&case);
                assert!(codes.contains(&refused.code()), "{case}: {refused}");
                vec![answer.expect(&case)]
            }
        };
        for answer in answers {
            assert_eq!(answer.rows.len(), search.rows_of(1), "{case}");
            assert_eq!(answer.shards, (1, 1), "{case}");
        }
    }
}
