//! A shard that the filter rules out comes back as another copy, and its answer
//! to how it stands is always too late for the version check. Its other answers
//! are not, and refuse the version that is remembered of it.

use super::boolean::of_beginnings;
use super::hybrid::cold_over;
use super::hybrid_shards::{placed_over, placing, relayed};
use super::queries::answer;
use super::query_ruled_out::{of_blue, shapes};
use super::ruled_out_down::{ask, sorted_fleet, Search, DIRECT};
use super::word_beginnings::document;
use super::*;
use pipestream_search::coordinator::FanoutLimits;
use std::time::Duration;

/// Longer than the version check of [`placed`] waits.
const LATE: Duration = Duration::from_millis(250);

/// A coordinator that remembers nothing yet.
fn placed(links: &[NodeLink]) -> CoordinatorServiceImpl {
    placed_over(links).with_limits(check_limits())
}

fn check_limits() -> FanoutLimits {
    FanoutLimits {
        version_check_timeout: Duration::from_millis(50),
        ..Default::default()
    }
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
async fn a_ruled_out_shard_that_restarts_refuses_no_query() {
    refuses_none(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_ruled_out_relay_whose_shard_restarts_refuses_no_query() {
    refuses_none(true).await;
}

/// The counts of the query's words are remembered, so it leaves the shard alone.
async fn refuses_none(relay: bool) {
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
        for _ in 0..3 {
            let found = answer(&service, &query).await.expect(&case);
            assert_eq!(found, whole, "{case}");
        }
        fleets.as_before();
    }
}

/// The shard tells its new version while the query is under way. What the query
/// pinned stays good for it, though the next one is to read the new version.
#[tokio::test(flavor = "multi_thread")]
async fn a_version_told_in_the_middle_of_a_query_does_not_refuse_it() {
    let fleets = Restarts::new().await;
    for (name, query) in shapes() {
        let service = placed(&fleets.0.links);
        let whole = answer(&service, &query).await.expect(name);
        fleets.come_back();
        // The other shard is asked again only after the answer has come.
        let other = &fleets.0.faults[1];
        other.change_after_any(1, tokio::time::sleep(LATE * 2));
        let found = answer(&service, &query).await.expect(name);
        assert_eq!(found, whole, "{name}");
        other.heal();
        fleets.as_before();
    }
}

/// A query for words nobody asked for yet needs the shard's counts at the
/// version it pinned. The shard has ended the remembered one, which refuses the
/// query once: the next one waits for the shard.
#[tokio::test(flavor = "multi_thread")]
async fn a_ruled_out_shard_that_restarts_refuses_new_words_once() {
    let fleets = Restarts::new().await;
    let mut refused = 0;
    for (name, query) in shapes() {
        let whole = answer(&placed(&fleets.0.links), &query).await.expect(name);
        let service = placed(&fleets.0.links);
        ask(&service, Search::Words, false).await.unwrap();
        fleets.come_back();
        if let Err(error) = answer(&service, &query).await {
            assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
            refused += 1;
        }
        for _ in 0..2 {
            let found = answer(&service, &query).await.expect(name);
            assert_eq!(found, whole, "{name}");
        }
        fleets.as_before();
    }
    assert!(refused > 0, "no query needed the counts of new words");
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
    assert_eq!(answer(&service, &vectors).await.unwrap(), whole);
    tokio::time::sleep(LATE * 3).await;
    fleets.0.faults[0].heal();
    fleets.0.faults[0].take_down(tonic::Code::Unavailable);
    assert_eq!(answer(&service, &vectors).await.unwrap(), whole);
}

/// Each copy numbers its versions on its own. What a replica says late, for a
/// primary that is slow, says nothing of the version remembered of that one.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_that_answers_late_leaves_what_is_remembered_of_the_primary() {
    const REPLICA: &str = "in-process://replica";
    let fleets = Restarts::new().await;
    // One reads the counts that are remembered, one the version alone.
    let read = ["text", "vectors, filtered"];
    let shapes = shapes().into_iter();
    for (name, query) in shapes.filter(|(name, _)| read.contains(name)) {
        let service = cold_over(&fleets.0.links, true)
            .with_link(REPLICA, fleets.1.links[0].clone())
            .with_replicas(vec![Some(REPLICA.into()), None]);
        let service = placing(service).with_limits(check_limits());
        let whole = answer(&service, &query).await.expect(name);
        // The primary fails after the check has ended, and the replica answers.
        fleets.0.faults[0].refuse_late("TermStats", LATE, tonic::Code::Unavailable);
        for _ in 0..2 {
            let found = answer(&service, &query).await.expect(name);
            assert_eq!(found, whole, "{name}");
            tokio::time::sleep(LATE * 2).await;
        }
        // It is gone now, and what was remembered of it still serves.
        fleets.0.faults[0].take_down(tonic::Code::Unavailable);
        fleets.1.faults[0].take_down(tonic::Code::Unavailable);
        let found = answer(&service, &query).await.expect(name);
        assert_eq!(found, whole, "{name}");
        fleets.0.faults[0].heal();
        fleets.1.faults[0].heal();
    }
}

/// The words of the query are remembered of the shard and those of its boost
/// are not. Both scores of a row are of one state all the same: the boost's
/// counts, read of the shard as it came back, do not go with the remembered ones.
/// A relay names no rows, so the shard behind it can't refuse the version.
#[tokio::test(flavor = "multi_thread")]
async fn a_boost_is_scored_in_the_same_state_as_the_text() {
    let fleet = sorted_fleet().await;
    let few = node(0, None).await;
    let gone = (0..ROWS as u64).filter(|row| row % 2 == 1 || *row > 20);
    delete(&few, gone.collect()).await;
    let faults = &fleet.faults[0];
    let shapes = shapes().into_iter();
    for (name, query) in shapes.filter(|(name, _)| name.contains("boosted by text")) {
        let links = [relayed(&fleet.links[0]).await, fleet.links[1].clone()];
        let whole = |service: CoordinatorServiceImpl| {
            let query = &query;
            async move { answer(&service, query).await.expect(name) }
        };
        let before = whole(placed(&links)).await;
        let service = placed(&links);
        let plain = QueryRequest {
            boosts: Vec::new(),
            selection_k: 0,
            ..query.clone()
        };
        answer(&service, &plain).await.expect(name);
        faults.restart_as(few.as_ref().clone());
        let after = whole(placed(&links)).await;
        assert_ne!(after, before, "{name}");
        faults.slow_answer("TermStats", LATE);
        let refused = answer(&service, &query).await.expect_err(name);
        assert!(is_stale_stats_epoch(&refused), "{name}: {refused}");
        for _ in 0..2 {
            let found = answer(&service, &query).await.expect(name);
            assert_eq!(found, after, "{name}");
        }
        faults.heal();
        faults.restart_as(fleet.nodes[0].as_ref().clone());
    }
}

/// The version of the ruled-out shard comes too late, and the words with it.
/// They are asked for by themselves then, at the remembered version.
#[tokio::test(flavor = "multi_thread")]
async fn words_asked_for_after_a_late_version_are_of_the_remembered_rows() {
    let mut apart = 0;
    for (name, query) in of_beginnings() {
        let query = of_blue(query);
        for passed in 0.. {
            let case = format!("{name}, a new word before call {passed}");
            let fleet = sorted_fleet().await;
            let service = placed(&fleet.links);
            let before = answer(&service, &query).await.expect(&case);
            let faults = &fleet.faults[0];
            faults.slow_answer("TermStats", LATE);
            let asked = faults.calls("ExpandTermPrefix");
            let node = fleet.nodes[0].clone();
            let write = async move { document(&node, "row 7new 7new").await };
            faults.change_after_any(passed, write);
            let read = answer(&service, &query).await;
            apart += faults.calls("ExpandTermPrefix") - asked;
            let changed = faults.changed();
            faults.heal();
            if !changed {
                break;
            }
            let after = answer(&placed(&fleet.links), &query).await.expect(&case);
            assert_ne!(before, after, "{case}");
            let read = read.expect(&case);
            assert!(read == before || read == after, "{case}: {read:?}");
        }
    }
    assert!(apart > 0, "the words always came with the version");
}

/// Behind a relay the shard comes back with fewer words, and its version comes
/// too late. A relay reads no rows of a version, so its words count only if they
/// are still of the remembered one.
#[tokio::test(flavor = "multi_thread")]
async fn words_of_a_late_relay_whose_shard_restarted_do_not_join_older_scores() {
    for (name, query) in of_beginnings() {
        let query = of_blue(query);
        for relay in [false, true] {
            let case = format!("{name}, relay {relay}");
            let restarts = Restarts::new().await;
            document(&restarts.0.nodes[0], "row 7lone 7lone").await;
            let mut links = restarts.0.links.clone();
            if relay {
                links[0] = relayed(&links[0]).await;
            }
            let service = placed(&links);
            let before = answer(&service, &query).await.expect(&case);
            let after = answer(&placed(&restarts.1.links), &query).await;
            let after = after.expect(&case);
            assert_ne!(before, after, "{case}");
            restarts.come_back();
            let mut last = None;
            for _ in 0..3 {
                let read = answer(&service, &query).await;
                if let Ok(found) = &read {
                    let whole = *found == before || *found == after;
                    assert!(whole, "{case}: {found:?}");
                }
                last = Some(read);
            }
            assert_eq!(last.unwrap().expect(&case), after, "{case}");
        }
    }
}
