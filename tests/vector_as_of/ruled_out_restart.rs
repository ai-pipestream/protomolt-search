//! A shard that the filter rules out comes back as another copy, and its answer
//! to how it stands is always too late for the version check. Its other answers
//! are not: it refuses the version that is remembered of it.

use super::hybrid_shards::{placed_over, relayed};
use super::queries::answer;
use super::query_ruled_out::shapes;
use super::ruled_out_down::{ask, sorted_fleet, Search, DIRECT};
use super::*;
use pipestream_search::coordinator::FanoutLimits;
use std::time::Duration;

/// Longer than the version check of [`placed`] waits.
const LATE: Duration = Duration::from_millis(250);

/// A coordinator that remembers nothing yet.
fn placed(links: &[NodeLink]) -> CoordinatorServiceImpl {
    placed_over(links).with_limits(FanoutLimits {
        version_check_timeout: Duration::from_millis(50),
        ..Default::default()
    })
}

/// Two fleets of the same rows. The node of shard 0 in the second one is what
/// shard 0 of the first comes back as.
struct Restarts(Fleet, Fleet);

impl Restarts {
    async fn new() -> Self {
        Self(sorted_fleet().await, sorted_fleet().await)
    }

    fn come_back(&self) {
        let faults = &self.0.faults[0];
        faults.restart_as(self.1.nodes[0].as_ref().clone());
        faults.slow_answer("TermStats", LATE);
    }

    fn as_before(&self) {
        let faults = &self.0.faults[0];
        faults.heal();
        faults.restart_as(self.0.nodes[0].as_ref().clone());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_ruled_out_shard_that_restarts_refuses_a_query_once() {
    refuses_once(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_ruled_out_relay_whose_shard_restarts_refuses_a_query_once() {
    refuses_once(true).await;
}

async fn refuses_once(relay: bool) {
    let fleets = Restarts::new().await;
    let mut links = fleets.0.links.clone();
    if relay {
        links[0] = relayed(&links[0]).await;
    }
    for (name, query) in shapes() {
        let case = format!("{name}, relay {relay}");
        let service = placed(&links);
        let whole = answer(&service, &query).await.expect(&case);
        fleets.come_back();
        if let Err(error) = answer(&service, &query).await {
            assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
        }
        for _ in 0..2 {
            let found = answer(&service, &query).await.expect(&case);
            assert_eq!(found, whole, "{case}");
        }
        fleets.as_before();
    }
}

/// `Bm25Search` and `HybridSearch` read the versions again by themselves.
#[tokio::test(flavor = "multi_thread")]
async fn a_ruled_out_shard_that_restarts_refuses_no_search() {
    let fleets = Restarts::new().await;
    for search in DIRECT {
        let whole = ask(&placed(&fleets.0.links), search, false).await.unwrap();
        // It remembers the counts of other words, or of the same ones.
        for before in [Search::Words, search] {
            let service = placed(&fleets.0.links);
            ask(&service, before, false).await.unwrap();
            fleets.come_back();
            let case = format!("{search:?} after {before:?}");
            for _ in 0..2 {
                let found = ask(&service, search, false).await.expect(&case);
                assert_eq!(found, whole, "{case}");
            }
            fleets.as_before();
        }
    }
}

/// The late answer is remembered in place of the version it proves out of
/// date: a query goes on under it when the shard is gone again.
#[tokio::test(flavor = "multi_thread")]
async fn a_version_that_comes_late_serves_the_next_query() {
    let fleets = Restarts::new().await;
    let (_, vectors) = shapes()
        .into_iter()
        .find(|(name, _)| *name == "vectors, filtered")
        .unwrap();
    let service = placed(&fleets.0.links);
    let whole = answer(&service, &vectors).await.unwrap();
    fleets.come_back();
    answer(&service, &vectors).await.unwrap_err();
    tokio::time::sleep(LATE * 3).await;
    fleets.0.faults[0].heal();
    fleets.0.faults[0].take_down(tonic::Code::Unavailable);
    assert_eq!(answer(&service, &vectors).await.unwrap(), whole);
}
