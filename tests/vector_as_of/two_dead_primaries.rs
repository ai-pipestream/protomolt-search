//! The primaries of two shards die in the middle of a search that must be complete,
//! and each has a replica with the same rows: the search is answered from those.

use super::hybrid::cold_over;
use super::start_over::{searches, Search, LONG};
use super::*;

const REPLICAS: [&str; 2] = ["in-process://a2", "in-process://b2"];

/// `fleet`, with the shards of `other` as the replicas of its own.
fn replicated(fleet: &Fleet, other: &Fleet) -> CoordinatorServiceImpl {
    let links = REPLICAS.iter().zip(&other.links);
    links
        .fold(cold_over(&fleet.links, false), |over, (name, link)| {
            over.with_link(name, link.clone())
        })
        .with_replicas(REPLICAS.map(|name| Some(name.into())).to_vec())
}

/// Both primaries go down after each call of the shard `counted`, in turn. Which of them
/// fails the search first is left to chance.
async fn whole_wherever_both_fail(searches: Vec<(String, Search)>, counted: usize) {
    let (fleet, other) = (fleet().await, fleet().await);
    for (name, search) in searches {
        let search = search.under(false, LONG, LONG);
        let service = replicated(&fleet, &other);
        let whole = search.ask(&service).await.expect(&name);
        for warm in [false, true] {
            for passed in 0.. {
                let case = format!("{name}, warm {warm}, after {passed} calls of {counted}");
                let service = replicated(&fleet, &other);
                if warm {
                    search.ask(&service).await.expect(&case);
                }
                let faults = fleet.faults.clone();
                match passed {
                    0 => all_down(&faults),
                    _ => {
                        let work = async move { all_down(&faults) };
                        fleet.faults[counted].change_after_any(passed - 1, work);
                    }
                }
                let found = search.ask(&service).await;
                let failed = passed == 0 || fleet.faults[counted].changed();
                fleet.faults.iter().for_each(Faults::heal);
                if !failed {
                    fleet.faults[counted].change_after_any(0, async {});
                    break;
                }
                let found = found.expect(&case);
                assert_eq!(found.rows, whole.rows, "{case}");
                assert!(!found.lacks_a_shard(), "{case}: {:?}", found.coverage);
            }
        }
    }
}

fn all_down(faults: &[Faults]) {
    for shard in faults {
        shard.take_down(tonic::Code::Unavailable);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_complete_search_outlives_the_primaries_of_two_shards() {
    tokio::join!(
        whole_wherever_both_fail(searches(), 0),
        whole_wherever_both_fail(searches(), 1),
    );
}
