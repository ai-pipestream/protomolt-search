//! A relay loses a child while another relay stands ready with copies of all its
//! shards: the answer is whole.

use super::behind_relays::{limited, Search, SEARCHES};
use super::*;
use common::in_process_node::serve_in_process;
use pipestream_search::relay::RelayService;
use tonic::Code;

/// A relay with a second copy, over other copies of the same shards. A child that is
/// lost costs no row then, whichever call it is lost to: the copy has them all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_copy_of_a_relay_answers_for_a_child_that_the_first_one_lost() {
    let mut cells = tokio::task::JoinSet::new();
    for search in SEARCHES.into_iter().chain([Search::Decomposed]) {
        for stream in [false, true] {
            cells.spawn(lost_after_each_call(search, stream));
        }
    }
    cells.join_all().await;
}

/// Both copies of a relay lack the child. The answer then lacks that child alone, and
/// not all that is behind the relay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_that_both_copies_of_a_relay_lack_costs_no_other_shard() {
    let fleet = FaultyFleet::start().await;
    for search in SEARCHES {
        for (stream, warm) in [(false, false), (false, true), (true, false), (true, true)] {
            let case = format!("{search:?}, stream {stream}, warm {warm}");
            let over = over_copied_relays(&fleet, [&fleet.primary; 2], stream);
            if warm {
                search.ask(&over, &fleet.qvec, true).await.expect(&case);
            }
            fleet.faults.take_down(Code::Unavailable);
            let answer = search.ask(&over, &fleet.qvec, true).await;
            let refused = search.ask(&over, &fleet.qvec, false).await;
            fleet.faults.heal();
            let answer = answer.expect(&case);
            let without_it = ((1, 1), search.rows_of(1));
            assert_eq!((answer.shards, answer.rows.len()), without_it, "{case}");
            assert_eq!(
                refused.expect_err(&case).code(),
                Code::Unavailable,
                "{case}"
            );
        }
    }
}

/// A coordinator over one relay whose replica is a relay too. Below both is the first
/// shard, and below each one of `second`.
fn over_copied_relays(
    fleet: &FaultyFleet,
    [one, other]: [&String; 2],
    stream: bool,
) -> CoordinatorServiceImpl {
    let links = [("one", one), ("other", other)].map(|(name, second)| {
        let below = limited(fleet.coordinator_of(&[&fleet.shard_0, second]))
            .with_stream_search(stream)
            .with_bm25_stream(stream);
        let relay = RelayService::new(std::sync::Arc::new(below));
        let (link, _) = serve_in_process(relay.into_server(pipestream_search::MAX_MESSAGE_BYTES));
        (format!("in-process://{name}"), link)
    });
    let [(one, to_one), (other, to_other)] = links;
    limited(fleet.coordinator_of(&[&one]))
        .with_link(&one, to_one)
        .with_link(&other, to_other)
        .with_replicas(vec![Some(other)])
        .with_stream_search(stream)
        .with_bm25_stream(stream)
}

async fn lost_after_each_call(search: Search, stream: bool) {
    let fleet = FaultyFleet::start().await;
    for warm in [false, true] {
        for calls in 0.. {
            let case = format!("{search:?}, stream {stream}, warm {warm}, after {calls} calls");
            let over = over_copied_relays(&fleet, [&fleet.primary, &fleet.steady], stream);
            if warm {
                search.ask(&over, &fleet.qvec, true).await.expect(&case);
            }
            let faults = fleet.faults.clone();
            fleet
                .faults
                .change_after_any(calls, async move { faults.take_down(Code::Unavailable) });
            let answer = search.ask(&over, &fleet.qvec, true).await.expect(&case);
            let lost = fleet.faults.changed();
            fleet.faults.heal();
            let whole = ((2, 0), search.rows_of(2));
            assert_eq!((answer.shards, answer.rows.len()), whole, "{case}");
            if !lost {
                assert!(warm || calls > 0, "{case}: nothing was asked");
                break;
            }
        }
    }
}
