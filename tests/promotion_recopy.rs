//! After a promotion, the copies left in the old primary's log, with real
//! nodes: they do not count toward the replication factor, they are not a
//! search replica, and the plane gives the shard fresh copies from the new
//! primary, on a node with no copy first and over a stale copy when no
//! other node is free.

mod common;

#[path = "common/dir.rs"]
mod dir;

#[path = "common/ingest.rs"]
mod ingest;

#[path = "promotion_failover/support.rs"]
mod support;

use std::sync::atomic::Ordering;
use std::time::Duration;

use pipestream_search::node_agent::NodeAgent;
use pipestream_search::pb::{ClusterPlan, PlacementActionKind, ShardReplicaState};
use support::*;

const LEASE_ENDS: Duration = Duration::from_millis(4_300);

/// a serves s0 with copies on b and c (factor 3). a's lease ends, b takes
/// over, and b's first write after the promotion starts its own log.
async fn failover_to_b(tag: &str) -> (Cluster, NodeAgent, NodeAgent) {
    let c = cluster(tag, 1, 3, 4_000).await;
    let beat = Heartbeat::start(&c.a);
    let b = c.placed_agent("b", 60_000).await;
    c.copies(&b, 1).await;
    let cc = c.placed_agent("c", 60_000).await;
    c.copies(&cc, 1).await;
    ingest_documents(&c.addrs_a[0], DOCS..DOCS + 10).await;
    flush(&c.addrs_a[0]).await;
    c.a.report_all().await.unwrap();
    for n in [&b, &cc] {
        n.run_once().await.unwrap();
        n.report_all().await.unwrap();
    }
    beat.stop().await;
    c.kill_a();
    tokio::time::sleep(LEASE_ENDS).await;
    let plan = reconcile(&c.control).await;
    assert_eq!(role(&plan, "s0", "b"), "primary");
    b.report_all().await.unwrap();
    let addr_b = b.shard_addr("s0").unwrap();
    ingest_documents(&addr_b, DOCS + 10..DOCS + 20).await;
    flush(&addr_b).await;
    b.report_all().await.unwrap();
    (c, b, cc)
}

fn copy_of<'a>(plan: &'a ClusterPlan, node: &str) -> &'a ShardReplicaState {
    plan.replicas
        .iter()
        .find(|r| r.shard_id == "s0" && r.node_id == node)
        .unwrap_or_else(|| panic!("node {node:?} holds no copy: {plan:?}"))
}

fn log_of(plan: &ClusterPlan, node: &str) -> String {
    let copy = copy_of(plan, node);
    copy.log_position
        .as_ref()
        .expect("a position")
        .log_id
        .clone()
}

fn copy_actions(plan: &ClusterPlan) -> Vec<(String, String)> {
    plan.actions
        .iter()
        .filter(|a| a.kind == PlacementActionKind::CopyReplica as i32)
        .map(|a| (a.target_node_id.clone(), a.reason.clone()))
        .collect()
}

/// No node is free, so the plane copies b's shard over c's stale copy. c
/// then follows b's log, holds b's writes, and is b's search replica.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_copy_is_replaced_in_place_when_no_node_is_free() {
    let (c, b, cc) = failover_to_b("in-place").await;
    let plan = reconcile(&c.control).await;
    assert_ne!(log_of(&plan, "c"), log_of(&plan, "b"));
    assert_eq!(
        copy_actions(&plan),
        vec![(
            "c".to_string(),
            "replace a copy left in another log".to_string()
        )]
    );
    let addr_b = b.shard_addr("s0").unwrap();
    assert_eq!(c.route(0), addr_b);
    let routes = c.coordinator.current_topology_routes();
    assert_eq!(routes[0].replica, None, "a stale copy is no replica");
    for _ in 0..5 {
        let _ = cc.run_once().await;
        cc.report_all().await.unwrap();
        b.report_all().await.unwrap();
        reconcile(&c.control).await;
    }
    assert_eq!(cc.stats().copies_completed.load(Ordering::Relaxed), 2);
    let plan = reconcile(&c.control).await;
    assert_eq!(log_of(&plan, "c"), log_of(&plan, "b"));
    assert!(copy_actions(&plan).is_empty(), "{plan:?}");
    let addr_c = cc.shard_addr("s0").unwrap();
    assert_eq!(counts(&addr_c).await, counts(&addr_b).await);
    let routes = c.coordinator.current_topology_routes();
    assert_eq!(routes[0].replica.as_deref(), Some(addr_c.as_str()));
}

/// A fourth node is free: the fresh copy goes there first, and c's stale
/// copy is only replaced once d counts and the factor still asks for one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_free_node_takes_the_fresh_copy_before_a_stale_one_is_replaced() {
    let (c, b, cc) = failover_to_b("free-node").await;
    let d = c.placed_agent("d", 60_000).await;
    let plan = reconcile(&c.control).await;
    assert_eq!(
        copy_actions(&plan),
        vec![("d".to_string(), "replication deficit".to_string())]
    );
    for _ in 0..5 {
        let _ = d.run_once().await;
        d.report_all().await.unwrap();
        b.report_all().await.unwrap();
        reconcile(&c.control).await;
    }
    assert_eq!(d.stats().copies_completed.load(Ordering::Relaxed), 1);
    let plan = reconcile(&c.control).await;
    assert_eq!(log_of(&plan, "d"), log_of(&plan, "b"));
    assert_eq!(
        copy_actions(&plan),
        vec![(
            "c".to_string(),
            "replace a copy left in another log".to_string()
        )]
    );
    let addr_d = d.shard_addr("s0").unwrap();
    assert_eq!(
        counts(&addr_d).await,
        counts(&b.shard_addr("s0").unwrap()).await
    );
    drop(cc);
}
