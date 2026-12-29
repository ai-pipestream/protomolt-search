//! What a node tells the plane of the copies that it does not have.

use std::time::Duration;

use super::lifecycle_tests::{agent_over, channel_to, run_loops, ScriptedPlane};
use super::state::REMOVED_DIR;
use super::{NodeAgent, PlacedShard, ServedShard};
use crate::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use crate::node::{NodeConfig, NodeServiceImpl};
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::cluster_control_server::ClusterControlServer;
use crate::pb::{
    ClusterNode, ClusterNodeState, ClusterPlan, PlacementAction, PlacementActionKind,
    ReconcileClusterRequest, RegisterNodeRequest, ReportShardRequest, ShardReplicaRole,
    ShardReplicaState,
};

fn copy_on(node_id: &str, role: ShardReplicaRole) -> ShardReplicaState {
    ShardReplicaState {
        shard_id: "s0".into(),
        node_id: node_id.into(),
        addr: format!("http://{node_id}"),
        generation: 3,
        hash_hi: u64::MAX,
        rows: 10,
        role: role as i32,
        ready: true,
        log_position: Some(crate::pb::LogPosition {
            wal_generation: 1,
            clock: 10,
            log_id: "log-s0".into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn node(node_id: &str, state: ClusterNodeState) -> ClusterNode {
    ClusterNode {
        node_id: node_id.into(),
        state: state as i32,
        ..Default::default()
    }
}

/// The plane counts on the copies on `a` and `b`, and routes to the first.
fn two_copies() -> ClusterPlan {
    ClusterPlan {
        nodes: ["a", "b"]
            .map(|id| node(id, ClusterNodeState::Active))
            .into(),
        replicas: vec![
            copy_on("a", ShardReplicaRole::Primary),
            copy_on("b", ShardReplicaRole::Replica),
        ],
        control_history: crate::node_agent::TEST_STATE.into(),
        ..Default::default()
    }
}

/// [`two_copies`] of each of `shard_ids`.
pub(super) fn two_copies_of(shard_ids: &[&str]) -> ClusterPlan {
    let mut plan = two_copies();
    let copies = std::mem::take(&mut plan.replicas);
    for shard_id in shard_ids {
        for copy in &copies {
            plan.replicas.push(ShardReplicaState {
                shard_id: shard_id.to_string(),
                ..copy.clone()
            });
        }
    }
    plan
}

/// What node `a`, which has removed its copies, reports when it reads `plan`.
async fn reported(plan: ClusterPlan, tag: &str) -> Vec<ShardReplicaState> {
    let plane = ScriptedPlane::new(0, &[15_000]);
    let agent = agent_over(channel_to(ClusterControlServer::new(plane.clone())), tag);
    agent.register().await.unwrap();
    for copy in &plan.replicas {
        agent.record_removal(&copy.shard_id).unwrap();
    }
    plane.plans.lock().unwrap().push_back(plan);
    assert_eq!(agent.report_all().await, Ok(0), "{tag}");
    std::fs::remove_dir_all(&agent.inner.config.data_dir).unwrap();
    let reported = plane.reported.lock().unwrap();
    reported.clone()
}

#[tokio::test]
async fn a_copy_that_is_gone_is_reported_when_another_can_take_over() {
    for role in [ShardReplicaRole::Primary, ShardReplicaRole::Replica] {
        let mut plan = two_copies();
        plan.replicas[0].role = role as i32;
        let gone = ShardReplicaState {
            ready: false,
            removed: true,
            role: ShardReplicaRole::Replica as i32,
            ..plan.replicas[0].clone()
        };
        assert_eq!(reported(plan, "gone").await, [gone]);
    }
}

/// The timer of the reports is a day away.
#[tokio::test(start_paused = true)]
async fn a_node_reports_what_is_gone_as_soon_as_it_starts() {
    let plane = ScriptedPlane::new(0, &[15_000]);
    plane.plans.lock().unwrap().extend(vec![two_copies(); 3]);
    let agent = agent_over(
        channel_to(ClusterControlServer::new(plane.clone())),
        "start",
    );
    agent.record_removal("s0").unwrap();
    run_loops(&agent, Duration::from_secs(1)).await;
    let reported = plane.reported.lock().unwrap();
    let reported: Vec<_> = reported
        .iter()
        .map(|it| (&*it.shard_id, it.ready))
        .collect();
    assert_eq!(reported, [("s0", false)]);
}

/// A report that the plane refuses is named, and the next one goes out.
#[tokio::test]
async fn a_refused_report_of_a_copy_that_is_gone_is_named() {
    let mut plane = ScriptedPlane::new(0, &[15_000]);
    plane.refused = &["s0"];
    let plan = two_copies_of(&["s0", "s1", "s2"]);
    plane.plans.lock().unwrap().push_back(plan);
    let agent = agent_over(
        channel_to(ClusterControlServer::new(plane.clone())),
        "refused",
    );
    agent.register().await.unwrap();
    for shard_id in ["s0", "s1", "s2"] {
        agent.record_removal(shard_id).unwrap();
    }
    let error = agent.report_all().await.unwrap_err();
    std::fs::remove_dir_all(&agent.inner.config.data_dir).unwrap();
    assert!(error.contains("report shard \"s0\""), "{error}");
    let reported = plane.reported.lock().unwrap();
    let reported: Vec<_> = reported
        .iter()
        .map(|it| (&*it.shard_id, it.ready))
        .collect();
    assert_eq!(reported, [("s1", false), ("s2", false)]);
}

/// The shard's rows are missing then. The copy keeps its role, and the plan says
/// why it is not served.
#[tokio::test]
async fn a_removed_copy_is_closed_while_no_other_can_take_over() {
    type Change = fn(&mut ClusterPlan);
    let changes: [(&str, Change); 5] = [
        ("alone", |plan| plan.replicas.truncate(1)),
        ("not-ready", |plan| plan.replicas[1].ready = false),
        ("other-shard", |plan| {
            plan.replicas[1].shard_id = "s1".into()
        }),
        ("draining", |plan| {
            plan.nodes[1] = node("b", ClusterNodeState::Draining)
        }),
        ("expired", |plan| {
            plan.nodes[1] = node("b", ClusterNodeState::Expired)
        }),
    ];
    for (name, change) in changes {
        let mut plan = two_copies();
        change(&mut plan);
        let copy = plan.replicas[0].clone();
        let [report] = &reported(plan, name).await[..] else {
            panic!("one report, {name}");
        };
        assert!(report.closed.contains("has removed"), "{name}: {report:?}");
        let closed = ShardReplicaState {
            ready: false,
            closed: report.closed.clone(),
            ..copy
        };
        assert_eq!(*report, closed, "{name}");
    }
}

/// The plane knows of these: it has no ready copy here, or it asked for the
/// removal and hears of its end.
#[tokio::test]
async fn what_the_plane_knows_is_not_reported() {
    let mut known = two_copies();
    known.replicas[0].ready = false;
    assert_eq!(reported(known, "known").await, []);

    let mut removal = PlacementAction {
        action_id: 7,
        kind: PlacementActionKind::DropReplica as i32,
        shard_id: "s0".into(),
        target_node_id: "a".into(),
        ..Default::default()
    };
    let mut asked = two_copies();
    asked.actions.push(removal.clone());
    assert_eq!(reported(asked, "asked").await, []);
    // One of another shard or on the other node is not that removal, and
    // neither is a copy that is to be made here.
    let (drop, copy) = (
        PlacementActionKind::DropReplica,
        PlacementActionKind::CopyReplica,
    );
    for (shard, target, kind) in [("s1", "a", drop), ("s0", "b", drop), ("s0", "a", copy)] {
        removal.shard_id = shard.into();
        removal.target_node_id = target.into();
        removal.kind = kind as i32;
        let mut plan = two_copies();
        plan.actions.push(removal.clone());
        let count = reported(plan, "another").await.len();
        assert_eq!(count, 1, "{shard} {target} {kind:?}");
    }
}

/// The worker can place a shard or end the use of one while the node reads the
/// plan, which can be older or newer than that.
#[tokio::test]
async fn a_shard_served_before_or_after_the_plan_was_read_is_not_gone() {
    let plane = ScriptedPlane::new(0, &[15_000]);
    let agent = agent_over(
        channel_to(ClusterControlServer::new(plane.clone())),
        "served",
    );
    agent.register().await.unwrap();
    agent.record_removal("s0").unwrap();
    let count = || plane.reported.lock().unwrap().len();
    let plan = two_copies();
    assert!(agent.report_gone(&["s0".into()], &plan).await.is_empty());
    assert_eq!(count(), 0, "served before");
    assert!(agent.report_gone(&["s1".into()], &plan).await.is_empty());
    assert_eq!(count(), 1, "another one was");
    let node = NodeServiceImpl::new(None, NodeConfig::default());
    let shard = ServedShard::configured("s0", node, "http://a", None);
    agent.shards().insert("s0".into(), shard);
    assert!(agent.report_gone(&[], &plan).await.is_empty());
    assert_eq!(count(), 1, "served after");
    std::fs::remove_dir_all(&agent.inner.config.data_dir).unwrap();
}

/// The disk of a shard, of all shards or of the whole data directory can be
/// one that is not mounted. The copies on it can have writes that no other has.
#[tokio::test]
async fn a_copy_whose_files_are_missing_is_not_gone() {
    let plane = ScriptedPlane::new(0, &[15_000]);
    let agent = agent_over(
        channel_to(ClusterControlServer::new(plane.clone())),
        "missing",
    );
    agent.register().await.unwrap();
    let place = agent.shard_dir("s0").unwrap();
    let shards = place.parent().unwrap();
    let data_dir = &agent.inner.config.data_dir;
    type Missing<'a> = (&'a str, &'a dyn Fn());
    let cases: [Missing<'_>; 5] = [
        ("the data directory", &|| ()),
        ("the shards", &|| std::fs::create_dir_all(shards).unwrap()),
        ("the shard", &|| std::fs::create_dir_all(&place).unwrap()),
        ("the end of a link", &|| {
            std::fs::create_dir_all(shards).unwrap();
            std::os::unix::fs::symlink("/not-mounted/s0", &place).unwrap();
        }),
        ("a readable disk", &|| {
            std::fs::create_dir_all(shards.parent().unwrap()).unwrap();
            std::fs::write(shards, "").unwrap();
        }),
    ];
    for (missing, arrange) in cases {
        std::fs::create_dir_all(data_dir).unwrap();
        arrange();
        assert!(agent.report_gone(&[], &two_copies()).await.is_empty());
        assert_eq!(*plane.reported.lock().unwrap(), [], "{missing} is missing");
        std::fs::remove_dir_all(data_dir).unwrap();
    }
}

/// The node has removed a copy and stops before it tells the plane, which
/// counts on that copy again. It can stop before all files are deleted, too.
#[tokio::test]
async fn a_removed_copy_is_gone_until_it_is_placed_again() {
    let plane = ScriptedPlane::new(0, &[15_000]);
    let channel = channel_to(ClusterControlServer::new(plane.clone()));
    let before = agent_over(channel.clone(), "removed");
    let copy = PlacedShard {
        shard_id: "s0".into(),
        hash_hi: u64::MAX,
        ..Default::default()
    };
    let record = before.removal("s0").unwrap();
    let rest = before.root().unwrap().join(REMOVED_DIR).join("s0");
    let count = || plane.reported.lock().unwrap().len();
    for (round, stopped_early) in [(1, false), (2, true)] {
        before.serve_placed(copy.clone()).await.unwrap();
        assert!(!record.exists(), "it is here, {round}");
        before.drop_placed("s0").await.unwrap().unwrap();
        if stopped_early {
            std::fs::remove_file(&record).unwrap();
            std::fs::create_dir_all(&rest).unwrap();
        }
        let agent = NodeAgent::new(before.inner.config.clone(), Vec::new());
        let control = ClusterControlClient::new(channel.clone());
        *agent.inner.control.lock().unwrap() = Some(control);
        agent.register().await.unwrap();
        assert_eq!(agent.open_placed().await, Ok(Vec::new()));
        assert!(agent.report_gone(&[], &two_copies()).await.is_empty());
        assert_eq!(count(), round, "{stopped_early}");
        // Somebody has put its files back, on a disk that is not mounted now.
        let place = agent.shard_dir("s0").unwrap();
        std::os::unix::fs::symlink("/not-mounted/s0", &place).unwrap();
        assert!(agent.report_gone(&[], &two_copies()).await.is_empty());
        assert_eq!(count(), round, "{stopped_early}");
        // It cannot be told whether somebody has.
        let shards = place.parent().unwrap();
        std::fs::remove_dir_all(shards).unwrap();
        std::fs::write(shards, "").unwrap();
        assert!(agent.report_gone(&[], &two_copies()).await.is_empty());
        assert_eq!(count(), round, "{stopped_early}");
        std::fs::remove_file(shards).unwrap();
    }
    std::fs::remove_dir_all(&before.inner.config.data_dir).unwrap();
}

/// The plane has heard of the end of a removal, or has no record of the copy.
#[tokio::test]
async fn a_removal_that_the_plane_knows_of_is_forgotten() {
    let plane = ScriptedPlane::new(0, &[15_000]);
    let agent = agent_over(
        channel_to(ClusterControlServer::new(plane.clone())),
        "known-removal",
    );
    agent.register().await.unwrap();
    let is_recorded = |shard_id: &str| agent.removal(shard_id).unwrap().exists();
    for shard_id in ["s0", "s1"] {
        agent.record_removal(shard_id).unwrap();
    }
    assert!(agent.report_gone(&[], &two_copies()).await.is_empty());
    assert!(is_recorded("s0"), "the plane has a copy of this node");
    assert!(!is_recorded("s1"), "the plane has none");
    let removal = PlacementAction {
        action_id: 7,
        shard_id: "s0".into(),
        ..Default::default()
    };
    let plan = ClusterPlan {
        control_history: crate::node_agent::TEST_STATE.into(),
        ..Default::default()
    };
    agent.execute_drop(&removal, &plan).await.unwrap();
    assert_eq!(*plane.completed.lock().unwrap(), [7]);
    assert!(!is_recorded("s0"));
    std::fs::remove_dir_all(&agent.inner.config.data_dir).unwrap();
}

/// The node starts while something else has the ports of its shards, here the
/// node before it. Each is on the disk, and is named with its reason and role.
#[tokio::test]
async fn shards_that_do_not_open_are_not_gone() {
    let plane = ScriptedPlane::new(0, &[15_000]);
    let channel = channel_to(ClusterControlServer::new(plane.clone()));
    let before = agent_over(channel.clone(), "not-open");
    for shard_id in ["s0", "s1"] {
        let shard = PlacedShard {
            shard_id: shard_id.into(),
            hash_hi: u64::MAX,
            ..Default::default()
        };
        before.serve_placed(shard).await.unwrap();
    }
    let agent = NodeAgent::new(before.inner.config.clone(), Vec::new());
    *agent.inner.control.lock().unwrap() = Some(ClusterControlClient::new(channel));
    agent.register().await.unwrap();
    assert_eq!(agent.open_placed().await, Ok(Vec::new()));
    let plan = two_copies_of(&["s0", "s1"]);
    plane.plans.lock().unwrap().push_back(plan);
    assert_eq!(agent.report_all().await, Ok(0));
    let reported = std::mem::take(&mut *plane.reported.lock().unwrap());
    let reasons = agent.closed_shards();
    for (report, shard_id) in reported.iter().zip(["s0", "s1"]) {
        assert_eq!((&*report.shard_id, report.ready), (shard_id, false));
        assert_eq!(report.role(), ShardReplicaRole::Primary);
        assert_eq!(report.closed, reasons[shard_id].reason);
    }
    assert_eq!(reported.len(), 2);
    before.stop();
    std::fs::remove_dir_all(&agent.inner.config.data_dir).unwrap();
}

/// Node `a` has removed its copy, which the plane counts on again. Searches go
/// to it until it says so, and to the other copy from then on.
#[tokio::test]
async fn the_plane_routes_to_the_other_copy_once_it_hears_that_one_is_gone() {
    let plane = DurableControlPlane::in_memory(ControlPolicy::default()).with_a_still_clock();
    let service = ClusterControlService::new(plane).into_server(crate::MAX_MESSAGE_BYTES);
    let channel = channel_to(service);
    let agent = agent_over(channel.clone(), "routes");
    agent.record_removal("s0").unwrap();
    let mut control = ClusterControlClient::new(channel);
    let other = RegisterNodeRequest {
        node_id: "b".into(),
        addr: "http://b".into(),
        ..Default::default()
    };
    let leases = [
        agent.register().await.unwrap(),
        control.register_node(other).await.unwrap().into_inner(),
    ];
    for (lease, replica) in leases.into_iter().zip(two_copies().replicas) {
        let report = ReportShardRequest {
            node_id: lease.node_id,
            lease_token: lease.lease_token,
            number: agent.turn().await.next_number(),
            replica: Some(replica),
            ..Default::default()
        };
        control.report_shard(report).await.unwrap();
    }
    for addr in ["http://a", "http://b", "http://b"] {
        let reconciled = control.reconcile_cluster(ReconcileClusterRequest::default());
        let plan = reconciled.await.unwrap().into_inner();
        let routes: Vec<&str> = plan.topology.iter().map(|it| it.addr.as_str()).collect();
        assert_eq!(routes, [addr]);
        assert_eq!(agent.report_all().await, Ok(0));
    }
    std::fs::remove_dir_all(&agent.inner.config.data_dir).unwrap();
}
