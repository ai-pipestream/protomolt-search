//! Searches whose shard fails once their rows are merged.

use super::tests::{fleet, partial, reasons, serve, strict, whole, Run};
use super::*;
use crate::pb::QueryIssueReason::{ResourceExhausted, ShardTimeout, ShardUnavailable, StartedOver};
use crate::query_status::lacks_a_child_status;

/// `shard` fails after the rows were merged.
fn lose_late(run: &CoordinatorServiceImpl, shard: usize, error: Status) -> Result<(), Status> {
    run.hold_shards();
    assert!(!run.lose_shard(shard, crate::pb::QueryStage::Rerank, &error, Duration::ZERO));
    Err(error)
}

fn last_dies(run: &CoordinatorServiceImpl) -> Result<(), Status> {
    lose_late(run, 2, Status::unavailable("gone late"))
}

#[tokio::test]
async fn a_shard_that_dies_late_is_left_out_of_another_run() {
    let (answer, runs) = serve(&fleet(), partial(), &[last_dies, whole]).await;
    let answer = answer.unwrap();
    assert_eq!((answer.shards_complete(), runs.len()), (2, 2));
    assert_eq!(reasons(&answer), [(Some(2), ShardUnavailable)]);
    assert_eq!(answer.issues[0].target, "http://c");
    assert_eq!(answer.issues[0].detail, "gone late");
    // The other shards are read where they were.
    assert_eq!(runs[1].node_addrs, runs[0].node_addrs);
    assert!(runs[1].entered().unwrap().is_lost(2));

    let silent: Run = |run| lose_late(run, 2, Status::deadline_exceeded("silent"));
    let (answer, _) = serve(&fleet(), partial(), &[silent, whole]).await;
    let answer = answer.unwrap();
    assert_eq!(reasons(&answer), [(Some(2), ShardTimeout)]);
    assert!(answer.coverage.unwrap().timed_out);
}

/// A shard broke off after an answer that stands, and another one dies late. Only that
/// one is left out.
#[tokio::test]
async fn a_shard_whose_answer_stands_stays_when_another_dies_late() {
    let stands: Run = |run| {
        let scope = run.entered().unwrap();
        scope.did_without(1, "http://b", &Status::unavailable("broke off"));
        last_dies(run)
    };
    let (answer, runs) = serve(&fleet(), partial(), &[stands, whole]).await;
    let answer = answer.unwrap();
    assert_eq!((answer.shards_complete(), runs.len()), (2, 2));
    assert_eq!(reasons(&answer), [(Some(2), ShardUnavailable)]);
    let next = runs[1].entered().unwrap();
    assert_eq!([0, 1, 2].map(|it| next.is_lost(it)), [false, false, true]);
}

/// Whoever wants every shard is refused, and so is a route that needs them all. An
/// error of the request's own takes no shard out either.
#[tokio::test]
async fn a_late_loss_ends_a_search_that_cannot_do_without_the_shard() {
    let counts: Run = |run| {
        let scope = run.entered().unwrap();
        scope.require_every_shard("a count").unwrap();
        last_dies(run)
    };
    let moved: Run = |run| {
        let _ = last_dies(run);
        Err(crate::stats_identity::stale_stats_epoch_status("moved"))
    };
    let invalid: Run = |run| lose_late(run, 2, Status::permission_denied("no"));
    let cases = [
        (strict(), last_dies as Run),
        (partial(), counts),
        (partial(), moved),
        (partial(), invalid),
    ];
    for (at, (asks, run)) in cases.into_iter().enumerate() {
        let (answer, runs) = serve(&fleet(), asks, &[run, whole]).await;
        assert_eq!((answer.is_err(), runs.len()), (true, 1), "case {at}");
    }
}

/// The shard's other copy comes first. When that one dies late too, the shard is left
/// out, and the answer still tells of both.
#[tokio::test]
async fn a_shard_is_left_out_once_both_copies_died() {
    let dies: Run = |run| lose_late(run, 0, Status::unavailable("gone late"));
    let (answer, runs) = serve(&fleet(), partial(), &[dies, dies, whole]).await;
    let answer = answer.unwrap();
    assert_eq!((answer.shards_complete(), runs.len()), (2, 3));
    assert_eq!(runs[1].node_addrs[0], "http://a2");
    let told = reasons(&answer);
    assert!(told.contains(&(Some(0), StartedOver)), "{told:?}");
    assert!(told.contains(&(Some(0), ShardUnavailable)), "{told:?}");
}

/// Shards that die one after the other cost a run each, and the last one ends the search.
#[tokio::test]
async fn a_search_ends_with_its_last_shard() {
    let alone = || fleet().with_replicas(vec![None; 3]);
    let first: Run = |run| lose_late(run, 0, Status::unavailable("one"));
    let second: Run = |run| lose_late(run, 1, Status::unavailable("two"));
    let third: Run = |run| lose_late(run, 2, Status::unavailable("three"));
    let (answer, runs) = serve(&alone(), partial(), &[first, second, whole]).await;
    assert_eq!((answer.unwrap().shards_complete(), runs.len()), (1, 3));
    let (answer, runs) = serve(&alone(), partial(), &[first, second, third, whole]).await;
    let told = "one; the search started over 2 times, the last time without the shard that \
                failed: three";
    assert_eq!((answer.unwrap_err().message(), runs.len()), (told, 3));
}

/// Too many runs on a fleet that is too busy make it worse: a second one that ends so
/// starts the last.
#[tokio::test]
async fn shards_that_are_too_busy_late_start_two_runs_at_most() {
    let alone = || fleet().with_replicas(vec![None; 3]);
    let first: Run = |run| lose_late(run, 0, Status::resource_exhausted("busy"));
    let second: Run = |run| lose_late(run, 1, Status::resource_exhausted("busy"));
    let (answer, runs) = serve(&alone(), partial(), &[first, whole]).await;
    let answer = answer.unwrap();
    assert_eq!((answer.shards_complete(), runs.len()), (2, 2));
    assert_eq!(reasons(&answer), [(Some(0), ResourceExhausted)]);
    let (answer, runs) = serve(&alone(), partial(), &[first, second, whole]).await;
    assert_eq!((answer.is_ok(), runs.len()), (true, 3));
    let four = ["a", "b", "c", "d"].map(|it| format!("http://{it}"));
    let four = CoordinatorServiceImpl::new(four.to_vec());
    let third: Run = |run| lose_late(run, 2, Status::resource_exhausted("busy"));
    let (answer, runs) = serve(&four, partial(), &[first, second, third, whole]).await;
    let code = answer.unwrap_err().code();
    assert_eq!((code, runs.len()), (tonic::Code::ResourceExhausted, 3));
}

/// A relay that has shards left is asked again, and gives its part when it is asked first.
/// One that comes back with as many left loses the same node late every time.
#[tokio::test]
async fn a_relay_with_shards_left_is_asked_again_as_long_as_it_has_fewer() {
    let two: Run = |run| lose_late(run, 2, lacks_a_child_status(Status::unavailable("node"), 2));
    let one: Run = |run| lose_late(run, 2, lacks_a_child_status(Status::unavailable("node"), 1));
    for (runs, complete) in [(vec![two, one, whole], 3), (vec![two, two, whole], 2)] {
        let count = runs.len();
        let (answer, runs) = serve(&fleet(), partial(), &runs).await;
        assert_eq!(answer.unwrap().shards_complete(), complete);
        assert_eq!(runs.len(), count);
        assert_eq!(runs[2].entered().unwrap().is_lost(2), complete == 2);
    }
}
