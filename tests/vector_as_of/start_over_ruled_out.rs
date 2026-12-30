//! A machine that serves two shards goes away in the middle of a search. One of
//! them has a replica elsewhere, and the filter rules the other out: that one has
//! no other copy, and nobody needs it.

use super::hybrid::cold_over;
use super::hybrid_shards::placing;
use super::query_ruled_out::of_blue;
use super::ruled_out_down::sorted_fleet;
use super::start_over::{searches, Search, LONG, REPLICA};
use super::*;

/// The searches, for blue rows only. The words with a beginning are read from all
/// shards.
fn of_blue_rows() -> Vec<(String, Search)> {
    let mut found = searches();
    found.retain(|(name, _)| !name.contains("beginning"));
    for (_, search) in &mut found {
        let blue = String::from("color == 'blue'");
        match search {
            Search::Text(request) => request.filter = blue,
            Search::Hybrid(request) => request.filter = blue,
            Search::Query(request) => **request = of_blue((**request).clone()),
        }
    }
    found
}

/// Before each call of each search in turn, counted on either of the two shards.
#[tokio::test(flavor = "multi_thread")]
async fn a_ruled_out_shard_on_the_same_machine_does_not_keep_a_search_from_starting_over() {
    let (fleet, other) = (sorted_fleet().await, sorted_fleet().await);
    // The placement freezes the shard map, so the replica has to be there before it.
    let service = placing(
        cold_over(&fleet.links, true)
            .with_link(REPLICA, other.links[1].clone())
            .with_replicas(vec![None, Some(REPLICA.into())]),
    );
    let (mut started_over, mut refused) = (0, Vec::new());
    for (name, search) in of_blue_rows() {
        let search = search.under(false, LONG, LONG);
        let whole = search.ask(&service).await.expect(&name);
        assert!(whole.issues.is_empty(), "{name}: {:?}", whole.issues);
        for counted in [0, 1] {
            for passed in 0.. {
                let machine = fleet.faults.clone();
                let down = async move {
                    for faults in &machine {
                        faults.take_down(tonic::Code::Unavailable);
                    }
                };
                fleet.faults[counted].change_after_any(passed, down);
                let found = search.ask(&service).await;
                let failed = fleet.faults[counted].changed();
                fleet.faults.iter().for_each(Faults::heal);
                fleet.faults[counted].change_after_any(0, async {});
                if !failed {
                    break;
                }
                let case = format!("{name}, after {passed} calls of shard {counted}");
                let found = match found {
                    Ok(found) => found,
                    Err(error) => {
                        refused.push(format!("{case}: {error}"));
                        continue;
                    }
                };
                assert_eq!(found.rows, whole.rows, "{case}");
                assert!(!found.lacks_a_shard(), "{case}");
                started_over += usize::from(found.started_over());
                // What the coordinator remembers is of the primaries again.
                search.ask(&service).await.expect(&case);
            }
        }
    }
    assert!(refused.is_empty(), "{refused:#?}");
    assert!(started_over > 0);
}
