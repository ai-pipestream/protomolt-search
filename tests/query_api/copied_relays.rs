//! A relay loses a child while another relay stands ready with copies of all its
//! shards: the answer is whole.

use super::behind_relays::{limited, Search, SEARCHES};
use super::*;
use common::in_process_node::serve_in_process;
use pipestream_search::relay::RelayService;
use tonic::Code;

/// A relay with a second copy, over other copies of the same shards. A child that
/// is lost before anything is scanned costs no row then: the copy has them all. A
/// relay's scan is taken without the child, whether there is a copy or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_copy_of_a_relay_answers_for_a_child_that_a_first_read_lost() {
    let mut cells = tokio::task::JoinSet::new();
    for search in SEARCHES {
        for stream in [false, true] {
            cells.spawn(lost_after_each_call(search, stream));
        }
    }
    cells.join_all().await;
}

/// A coordinator over one relay whose replica is a relay over the other copy.
fn over_copied_relays(fleet: &FaultyFleet, stream: bool) -> CoordinatorServiceImpl {
    let links = [("one", &fleet.primary), ("other", &fleet.steady)].map(|(name, second)| {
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
    let scans = || ["StreamSearch", "SearchShard"].map(|rpc| fleet.faults.calls(rpc));
    let mut told = 0;
    for warm in [false, true] {
        for calls in 0.. {
            let case = format!("{search:?}, stream {stream}, warm {warm}, after {calls} calls");
            let over = over_copied_relays(&fleet, stream);
            if warm {
                search.ask(&over, &fleet.qvec, true).await.expect(&case);
            }
            let before = scans();
            let faults = fleet.faults.clone();
            fleet
                .faults
                .change_after_any(calls, async move { faults.take_down(Code::Unavailable) });
            let answer = search.ask(&over, &fleet.qvec, true).await.expect(&case);
            let lost = fleet.faults.changed();
            fleet.faults.heal();
            if scans() == before {
                let whole = ((2, 0), search.rows_of(2));
                assert_eq!((answer.shards, answer.rows.len()), whole, "{case}");
                told += usize::from(lost);
            }
            if !lost {
                break;
            }
        }
    }
    // `Search` reads at no version it pinned: its scan asks the first relay again.
    let scanned_without = matches!(search, Search::Vector);
    assert!(
        told > 0 || scanned_without,
        "{search:?}: nothing was lost before the scan"
    );
}
