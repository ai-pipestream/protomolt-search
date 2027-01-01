//! A former primary comes back after a takeover. With nothing of its own it is a
//! ready copy again by itself; with records the new primary never read it is kept,
//! named, and no route leads to it; and it never leads again without the new
//! primary's rows.

use super::lead_tests::two_copies;
use super::moves_tests::Move;
use super::split::retry_tests::add_rows;
use super::takeover_tests::texts_at;
use super::NodeAgent;
use crate::pb::ShardReplicaState;

const ON_C: &str = "on c after the takeover";
const ONLY_ON_A: &str = "only on a";

async fn has(agent: &NodeAgent, text: &str) -> bool {
    let Some(addr) = agent.shard_addr("s0") else {
        return false;
    };
    texts_at(&addr).await.iter().any(|it| it.contains(text))
}

async fn copy_of(it: &Move, node_id: &str) -> ShardReplicaState {
    let plan = it.plan().await;
    let copy = plan.replicas.iter().find(|it| it.node_id == node_id);
    copy.unwrap().clone()
}

/// A few rounds of the two nodes.
async fn rounds(one: &NodeAgent, other: &NodeAgent) {
    for _ in 0..4 {
        let _ = one.report_all().await;
        let _ = one.run_once().await;
        let _ = other.report_all().await;
        let _ = other.run_once().await;
    }
}

/// `a` is lost (with `tail` written to it alone first) and `c` takes over and
/// takes a row; `a` signs on again and reports.
async fn taken_over(tag: &str, tail: bool) -> std::sync::Arc<Move> {
    let it = two_copies(tag).await;
    it.a.report_all().await.unwrap();
    if tail {
        let a_addr = it.a.shard_addr("s0").unwrap();
        add_rows(&a_addr, &[ONLY_ON_A.into()]).await.unwrap();
    }
    it.lose(&it.a).await;
    it.c.lead_once().await.unwrap();
    let c_addr = it.c.shard_addr("s0").unwrap();
    add_rows(&c_addr, &[ON_C.into()]).await.unwrap();
    it.c.report_all().await.unwrap();
    it.a.register().await.unwrap();
    it.a.report_all().await.unwrap();
    it
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_former_primary_with_nothing_of_its_own_comes_back_as_a_ready_copy() {
    let it = taken_over("back-by-itself", false).await;
    let back = copy_of(&it, "a").await;
    rounds(&it.c, &it.a).await;
    let whole = has(&it.a, ON_C).await;
    let after = copy_of(&it, "a").await;
    it.a.stop();
    it.ended();
    assert!(back.log_position.is_some(), "{back:?}");
    assert!(
        whole,
        "the former primary did not take the new primary's image"
    );
    assert!(after.ready, "{after:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_former_primary_with_a_tail_is_kept_named_and_not_routed() {
    let it = taken_over("back-with-a-tail", true).await;
    rounds(&it.c, &it.a).await;
    let kept = has(&it.a, ONLY_ON_A).await;
    let plan = it.plan().await;
    let a_addr = it.a.shard_addr("s0").unwrap();
    let routed =
        (plan.topology.iter()).any(|route| [&route.addr, &route.replica].contains(&&a_addr));
    it.a.stop();
    it.ended();
    let named = plan.refused_actions.iter().any(|refused| {
        refused.reason.contains("node \"a\"") && refused.reason.contains("give-up-copy")
    });
    assert!(kept, "an image went over the only copy of a row");
    assert!(
        !routed,
        "a route leads to a copy that lacks the primary's rows"
    );
    assert!(named, "{:?}", plan.refused_actions);
}

/// `c` is lost too before `a` has its image: `a` lacks the row `c` took, so it
/// does not lead, and takes no write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_former_primary_back_during_a_second_failover_does_not_lead_without_the_rows() {
    let it = taken_over("back-in-a-second-failover", false).await;
    it.lose(&it.c).await;
    let _ = it.a.lead_once().await;
    let _ = it.a.report_all().await;
    let primary = it.primary().await;
    let a_addr = it.a.shard_addr("s0").unwrap();
    let written = add_rows(&a_addr, &["to a".into()]).await;
    it.a.stop();
    it.ended();
    assert_eq!(primary, "c");
    assert!(written.is_err(), "a took a write without the rows of c");
}
