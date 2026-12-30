//! The children of a split that is not finished stand on their node, and no
//! topology names them: what the control plane hears of them, and what a
//! copy of a shard with the same name does with them.

use std::path::Path;

use tonic::transport::Channel;

use crate::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use crate::harness::{nodelay_incoming, serve_node};
use crate::node::{NodeConfig, NodeServiceImpl};
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::{
    ClusterPlan, PlacementActionKind, ReconcileClusterRequest, ReportShardRequest, ShardReplicaRole,
};

use super::super::host::node_health;
use super::super::{NodeAgent, ServedShard};
use super::retry_tests::{
    agent_under, directory, install_from, place_without_a_record, planned, shard_config, source,
    tick_at, CHILDREN, MEBI, ROWS,
};
use crate::slot_range::rows_of;

/// A control plane without a node yet.
pub(super) struct Plane {
    pub(super) addr: String,
    pub(super) client: ClusterControlClient<Channel>,
    pub(super) clock: DurableControlPlane,
}

impl Plane {
    pub(super) async fn start(dir: &Path, replication_factor: usize, split_rows: u64) -> Self {
        let policy = ControlPolicy {
            lease_ms: 60_000,
            replication_factor,
            split_rows,
            merge_rows: 0,
            compact_segments: u32::MAX,
            compact_tombstone_ppm: 1_000_000,
            history_limit: 8,
        };
        let plane = DurableControlPlane::open(dir.join("control.json"), policy).unwrap();
        let clock = plane.with_a_still_clock();
        let service =
            ClusterControlService::new(clock.clone()).into_server(crate::MAX_MESSAGE_BYTES);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let server = tonic::transport::Server::builder().add_service(service);
        tokio::spawn(server.serve_with_incoming(nodelay_incoming(listener)));
        let client = ClusterControlClient::connect(addr.clone()).await.unwrap();
        Self {
            addr,
            client,
            clock,
        }
    }

    /// Make `node`'s copy of `shard` the primary, as an operator does for a
    /// copy that a plane with no primary on record took for a replica.
    pub(super) async fn force_primary(&mut self, shard: &str, node: &str) {
        let request = crate::pb::ForcePromoteReplicaRequest {
            collection: String::new(),
            shard_id: shard.to_string(),
            node_id: node.to_string(),
            accept_record_loss: true,
        };
        self.client.force_promote_replica(request).await.unwrap();
    }

    pub(super) async fn reconcile(&mut self) -> ClusterPlan {
        let request = ReconcileClusterRequest::default();
        let plan = self.client.reconcile_cluster(request).await.unwrap();
        plan.into_inner()
    }
}

/// `(shard, node)` of every copy the plan records.
pub(super) fn recorded(plan: &ClusterPlan) -> Vec<(&str, &str)> {
    let replicas = plan.replicas.iter();
    replicas
        .map(|record| (record.shard_id.as_str(), record.node_id.as_str()))
        .collect()
}

/// An empty configured shard on the ids of the mebi `part`.
async fn empty_shard(dir: &Path, shard_id: &str, part: u64) -> ServedShard {
    let config = NodeConfig {
        slot_offset: part * MEBI,
        slot_limit: Some((part + 1) * MEBI),
        ..shard_config(Some(dir.join(shard_id)))
    };
    let node = NodeServiceImpl::open(config, None).unwrap();
    let (addr, _server) = serve_node(node.clone()).await;
    ServedShard::configured(shard_id, node, addr, Some((0, u64::MAX)))
}

fn serve_also(agent: &NodeAgent, shard: ServedShard) {
    agent.shards().insert(shard.shard_id.clone(), shard);
}

/// The plane holds the ids of the children for the split, so it takes no
/// report of a child before the split is complete.
#[tokio::test]
async fn a_split_in_progress_does_not_stop_the_reports_of_the_other_shards() {
    let dir = directory("reports");
    let mut plane = Plane::start(&dir, 1, ROWS - 1).await;
    let agent = agent_under(&dir, "a", &plane.addr, source(&dir).await);
    agent.register().await.unwrap();
    assert_eq!(agent.report_all().await, Ok(1));
    let plan = plane.reconcile().await;
    let (action, _) = planned("a", 1);
    assert_eq!(plan.actions.len(), 1);
    assert_eq!(plan.actions[0].child_slot_ranges, action.child_slot_ranges);

    place_without_a_record(&agent).await;
    serve_also(&agent, empty_shard(&dir, "s1", 3).await);
    assert_eq!(agent.report_all().await, Ok(2));
    let plan = plane.reconcile().await;
    assert_eq!(recorded(&plan), [("s0", "a"), ("s1", "a")]);
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A node can stop after the plane took the children and before their
/// records say so. They serve from then on, so they are reported.
#[tokio::test]
async fn a_child_that_the_plan_names_is_reported() {
    let dir = directory("named-child");
    let plane = Plane::start(&dir, 1, u64::MAX).await;
    let agent = agent_under(&dir, "a", &plane.addr, source(&dir).await);
    agent.register().await.unwrap();
    place_without_a_record(&agent).await;
    assert_eq!(agent.report_all().await, Ok(1));
    assert_eq!(agent.report_shard(CHILDREN[0]).await, Ok(true));
    assert_eq!(agent.report_all().await, Ok(2));
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_refused_report_does_not_stop_the_later_ones() {
    let dir = directory("refused-report");
    let mut plane = Plane::start(&dir, 1, u64::MAX).await;
    let first = empty_shard(&dir, "r0", 0).await;
    let agent = agent_under(&dir, "a", &plane.addr, first);
    serve_also(&agent, empty_shard(&dir, "r1", 0).await);
    serve_also(&agent, empty_shard(&dir, "r2", 0).await);
    serve_also(&agent, empty_shard(&dir, "r3", 3).await);
    agent.register().await.unwrap();
    let refused = agent.report_all().await.unwrap_err();
    for shard in ["\"r1\"", "\"r2\""] {
        assert!(refused.contains(shard), "{refused}");
    }
    let plan = plane.reconcile().await;
    assert_eq!(recorded(&plan), [("r0", "a"), ("r3", "a")]);
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Node a placed the children and lost its lease. Node b had a copy of the
/// source, split it and serves the children, on ids of their own. Now a is
/// to hold a copy of b's `s0-0`, and has a shard of that name.
#[tokio::test]
async fn a_copy_takes_the_place_of_a_child_whose_split_another_node_finished() {
    let dir = directory("two-splits");
    let mut plane = Plane::start(&dir, 2, u64::MAX).await;
    let (at_a, at_b) = (dir.join("a"), dir.join("b"));
    let a = agent_under(&at_a, "a", &plane.addr, source(&at_a).await);
    tick_at(&a, 1).await.unwrap();
    let b = agent_under(&at_b, "b", &plane.addr, source(&at_b).await);
    tick_at(&b, 5).await.unwrap();
    a.register().await.unwrap();
    let lease = b.register().await.unwrap();
    let served = b.served(CHILDREN[0]).unwrap();
    let mut primary = b
        .replica_state(&served, &planned("b", 5).1)
        .await
        .unwrap()
        .unwrap();
    primary.role = ShardReplicaRole::Primary as i32;
    primary.ready = true;
    let report = ReportShardRequest {
        node_id: "b".to_string(),
        lease_token: lease.lease_token,
        number: b.turn().await.next_number(),
        replica: Some(primary.clone()),
        ..Default::default()
    };
    plane.client.report_shard(report).await.unwrap();
    let plan = plane.reconcile().await;
    let [copy] = plan.actions.as_slice() else {
        panic!("one copy is due: {:?}", plan.actions);
    };
    assert_eq!(copy.kind, PlacementActionKind::CopyReplica as i32);
    assert_eq!(copy.target_node_id, "a");

    a.run_once().await.unwrap();
    let copied = node_health(&a.shard_addr(CHILDREN[0]).unwrap(), Default::default()).await;
    let copied = copied.unwrap();
    assert_eq!(copied.slot_offset, 5 * MEBI, "the ids of the primary");
    assert_eq!(rows_of(&copied), primary.rows);
    let plan = plane.reconcile().await;
    assert_eq!(recorded(&plan), [(CHILDREN[0], "a"), (CHILDREN[0], "b")]);
    assert_eq!(plan.replicas[0].slot_offset, plan.replicas[1].slot_offset);
    for agent in [a, b] {
        agent.stop();
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The disk of the source is lost while its split waits, or right before the split is
/// completed. No empty children take the place of its rows, and a backup brings those
/// back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_split_of_a_shard_that_lost_its_rows_does_not_go_on() {
    for is_built in [false, true] {
        let dir = directory(&format!("lost-source-{is_built}"));
        let mut plane = Plane::start(&dir, 1, ROWS - 1).await;
        let agent = agent_under(&dir, "a", &plane.addr, source(&dir).await);
        agent.register().await.unwrap();
        agent.report_all().await.unwrap();
        assert_eq!(plane.reconcile().await.actions.len(), 1);
        if is_built {
            let reached = std::sync::Arc::new(tokio::sync::Notify::new());
            let reach = std::sync::Arc::clone(&reached);
            agent.set_before_complete(Some(std::sync::Arc::new(move || {
                reach.notify_one();
                Box::pin(std::future::pending())
            })));
            tokio::select! {
                done = agent.run_once() => panic!("the split is complete: {done:?}"),
                () = reached.notified() => {}
            }
        }
        let backup = agent.shard_addr("s0").unwrap();
        agent.stop();
        let node = NodeServiceImpl::open(shard_config(Some(dir.join("empty"))), None).unwrap();
        let (addr, _server) = serve_node(node.clone()).await;
        let shard = ServedShard::configured("s0", node.clone(), addr, Some((0, u64::MAX)));
        let again = agent_under(&dir, "a", &plane.addr, shard);
        again.register().await.unwrap();
        for _ in 0..4 {
            let _ = again.report_all().await;
            let _ = again.run_once().await;
            let plan = plane.reconcile().await;
            assert_eq!(recorded(&plan), [("s0", "a")]);
            assert_eq!(plan.replicas[0].rows, ROWS);
            assert!(!plan.replicas[0].closed.is_empty() && node.closed_for().is_some());
        }
        install_from(&again.shard_addr("s0").unwrap(), &backup).await;
        again.report_all().await.unwrap();
        assert_eq!(node.closed_for(), None);
        again.stop();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
