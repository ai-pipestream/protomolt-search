//! A node that has lost its control plane, while clients still reach it.

use std::time::Duration;

use super::lead_tests::two_copies;
use super::lifecycle_tests::{agent_over, channel_to, ScriptedPlane};
use super::moves_tests::Move;
use super::split::retry_tests::add_rows;
use super::NodeAgent;
use crate::pb::cluster_control_server::ClusterControlServer;

/// Longer than the lease of a test's node.
const LEASE_OVER: Duration = Duration::from_secs(61);

/// `a` has the shard and `c` a copy of it, and `a` has heard of that one.
async fn two_known_copies(tag: &str) -> std::sync::Arc<Move> {
    let it = two_copies(tag).await;
    it.a.renew().await.unwrap();
    let copies = it.plan().await.replicas;
    assert_eq!(copies.iter().filter(|copy| copy.ready).count(), 2);
    it
}

/// A client that has the first routes writes a row to the shard at `agent`.
async fn write_to(agent: &NodeAgent) -> Result<(), String> {
    let addr = agent.shard_addr("s0").unwrap();
    let written = add_rows(&addr, &["by an old route".into()]).await;
    written.map_err(|refused| {
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        refused.message().to_string()
    })
}

/// The node reaches the plane again, and says what it has.
async fn comes_back(agent: &NodeAgent) {
    agent.renew().await.unwrap();
    agent.report_all().await.unwrap();
}

async fn primary_after_a_look(it: &Move) -> String {
    it.reconcile().await;
    it.primary().await
}

/// Each row that `a` took after `c` had the shard was gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_is_cut_off_stops_before_another_one_takes_over() {
    let it = two_known_copies("cut-off").await;
    write_to(&it.a).await.unwrap();
    it.let_pass(LEASE_OVER);
    // Before the plane has looked, and after.
    let ended = "its lease has ended";
    assert!(write_to(&it.a).await.unwrap_err().contains(ended));
    comes_back(&it.c).await;
    assert_eq!(primary_after_a_look(&it).await, "c");
    assert!(write_to(&it.a).await.unwrap_err().contains(ended));
    assert!(!it.takes_writes().await);
    it.c.run_once().await.unwrap();
    assert!(it.takes_writes().await);

    // It is only the second copy when it is back.
    it.a.renew().await.unwrap();
    write_to(&it.a).await.unwrap_err();
    it.a.report_all().await.unwrap();
    it.a.settle_moves(&it.plan().await).await.unwrap();
    let c = it.c.shard_addr("s0").unwrap();
    let why = format!("another node has the primary copy of the shard, at {c:?}");
    assert!(write_to(&it.a).await.unwrap_err().contains(&why));
    assert_eq!(it.primary().await, "c");
    it.a.stop();
    it.ended();
}

/// The lead loop can still have a plan from before that. The node that has the shard
/// now needs neither its worker nor its next report to take writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_is_cut_off_opens_nothing_by_an_old_plan() {
    let it = two_known_copies("cut-off-old-plan").await;
    let before = it.plan().await;
    it.let_pass(LEASE_OVER);
    it.a.lead_by(&before).await.unwrap();
    let ended = "its lease has ended";
    assert!(write_to(&it.a).await.unwrap_err().contains(ended));
    comes_back(&it.c).await;
    assert_eq!(primary_after_a_look(&it).await, "c");
    it.a.lead_by(&before).await.unwrap();
    assert!(write_to(&it.a).await.unwrap_err().contains(ended));
    assert!(!it.takes_writes().await);
    it.c.lead_once().await.unwrap();
    assert!(it.takes_writes().await);

    // It has a lease again, which does not name the shard.
    it.a.renew().await.unwrap();
    it.a.lead_by(&before).await.unwrap();
    write_to(&it.a).await.unwrap_err();
    it.a.stop();
    it.ended();
}

/// The plane stood still for longer than a lease. `a` is well, but `c` is the first
/// to reach the plane again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_whose_plane_stood_still_goes_on_once_it_is_back() {
    for c_is_first in [true, false] {
        let it = two_known_copies(&format!("plane-stood-still-{c_is_first}")).await;
        it.let_pass(LEASE_OVER);
        write_to(&it.a).await.unwrap_err();
        let (first, then) = match c_is_first {
            true => (&it.c, &it.a),
            false => (&it.a, &it.c),
        };
        comes_back(first).await;
        let new = primary_after_a_look(&it).await;
        assert_eq!(new, first.node_id());
        first.run_once().await.unwrap();
        assert!(it.takes_writes().await, "{new} has the shard");
        then.renew().await.unwrap();
        let _ = then.run_once().await;
        write_to(then).await.unwrap_err();
        assert_eq!(it.primary().await, new);
        it.a.stop();
        it.ended();
    }
}

/// Nobody can take over from `a` while it does not know of another copy. So it takes
/// writes without a lease, and `c` waits for them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_with_one_copy_takes_writes_without_the_plane() {
    // There is no other node yet that could have a copy.
    let it = Move::alone("one-copy").await;
    it.let_pass(LEASE_OVER);
    assert!(it.takes_writes().await);
    it.c.register().await.unwrap();
    for _ in 0..3 {
        assert_eq!(primary_after_a_look(&it).await, "a");
        let _ = it.c.run_once().await;
    }
    assert_eq!(it.c.shard_ids(), ["s0"], "it has begun a copy");
    assert!(it.takes_writes().await);

    // It is back, and `c` gets what it took meanwhile.
    comes_back(&it.a).await;
    for _ in 0..3 {
        let _ = it.c.run_once().await;
        it.a.run_once().await.unwrap();
    }
    assert!(it.takes_writes().await);
    it.c.run_once().await.unwrap();
    assert_eq!(it.moved().await, *it.taken.lock().unwrap());
    // From now on it is like any other.
    it.let_pass(LEASE_OVER);
    write_to(&it.a).await.unwrap_err();
    comes_back(&it.c).await;
    assert_eq!(primary_after_a_look(&it).await, "c");
    it.a.stop();
    it.ended();
}

/// `c` has a ready copy, and `a` had the only one until then. One renewal of `a` is all
/// that it takes: from then on `a` stops with its lease, and `c` takes over. If `a` is
/// cut off before that, it goes on, and `c` waits. A report of `a` does it as well, since
/// the node renews at once when the plan has another copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_right_to_go_on_alone_ends_with_the_next_renewal() {
    for renews in [false, true] {
        let it = Move::alone(&format!("next-renewal-{renews}")).await;
        it.c.register().await.unwrap();
        it.reconcile().await;
        it.c.run_once().await.unwrap();
        let copies = it.plan().await.replicas;
        assert!(
            copies.len() == 2 && copies.iter().all(|copy| copy.ready),
            "{copies:?}"
        );
        if renews {
            it.a.renew().await.unwrap();
        }
        it.let_pass(LEASE_OVER);
        comes_back(&it.c).await;
        let new = primary_after_a_look(&it).await;
        assert_eq!(new, if renews { "c" } else { "a" });
        assert_eq!(write_to(&it.a).await.is_ok(), !renews);
        it.a.stop();
        it.ended();
    }
}

/// Another node can have the shard since this one stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_takes_no_writes_before_it_has_a_lease() {
    let it = Move::alone("no-lease-yet").await;
    it.a.inner.grants.end();
    let why = write_to(&it.a).await.unwrap_err();
    assert!(
        why.contains("has no lease from its control plane yet"),
        "{why}"
    );
    it.a.register().await.unwrap();
    write_to(&it.a).await.unwrap();
    it.a.stop();
    it.ended();
}

/// The other copy need not wait for the next renewal then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_does_not_go_on_alone_once_it_has_read_of_another_copy() {
    let it = Move::alone("read-of-another").await;
    assert_eq!(it.a.inner.grants.of("s0"), Some(true));
    it.c.register().await.unwrap();
    it.reconcile().await;
    let plan = it.plan().await;
    assert_eq!(it.a.inner.grants.of("s0"), Some(true));
    it.a.take_what_is_due(&plan).await;
    assert_eq!(it.a.inner.grants.of("s0"), Some(false));
    it.a.stop();
    it.ended();
}

/// The plane goes by that when an answer got lost. A right it forgot too early
/// would let another copy take over while this node still takes writes.
#[tokio::test]
async fn a_node_says_which_lease_it_goes_by() {
    let mut plane = ScriptedPlane::new(0, &[15_000]);
    plane.failed = Some((1, tonic::Code::Unavailable));
    let channel = channel_to(ClusterControlServer::new(plane.clone()));
    let agent = agent_over(channel, "says-its-lease");
    agent.register().await.unwrap();
    agent.renew().await.unwrap();
    agent.renew().await.unwrap_err();
    agent.renew().await.unwrap();
    agent.register().await.unwrap();
    assert_eq!(*plane.heard.lock().unwrap(), [0, 1, 2, 3]);
    std::fs::remove_dir_all(&agent.inner.config.data_dir).unwrap();
}
