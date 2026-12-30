//! `SPLIT_SHARD` of a shard with a replica: the other node removes its copy of
//! the shard and gets copies of the children.

use super::sub_range::{fleet_under, open_shard, Fleet};
use super::*;
use pipestream_search::node_agent::collection_root;

/// Node b of `dir`, with a copy of the shard that the plane has node a split.
async fn copy_beside_a_split(dir: &std::path::Path) -> (Fleet, NodeAgent) {
    let shard = open_shard(dir.join("a/s0/shard"), 0).await;
    for i in 0..DOCS {
        ingest_keyed(&shard.1, i).await.unwrap();
    }
    client(&shard.1).await.flush(FlushRequest {}).await.unwrap();
    let policy = ControlPolicy {
        lease_ms: 60_000,
        replication_factor: 2,
        split_rows: 35,
        merge_rows: 0,
        compact_segments: u32::MAX,
        compact_tombstone_ppm: 1_000_000,
        history_limit: 8,
    };
    let fleet = fleet_under(dir, vec![shard], &[(0, u64::MAX)], policy).await;
    let config = NodeAgentConfig {
        node_id: "b".to_string(),
        failure_domain: "rack-b".to_string(),
        data_dir: dir.join("b-data"),
        ..agent_config(dir, &fleet.control_addr, "http://127.0.0.1:1")
    };
    let other = NodeAgent::new(config, Vec::new());
    crate::common::fixed_disk(&other);
    for agent in [&fleet.agent, &other] {
        agent.register().await.unwrap();
        agent.report_all().await.unwrap();
    }
    reconcile(&fleet.control_addr).await;
    other.run_once().await.unwrap();
    assert_eq!(other.shard_ids(), ["s0"]);
    let plan = reconcile(&fleet.control_addr).await;
    let split = PlacementActionKind::SplitShard as i32;
    assert!(plan.actions.iter().any(|action| action.kind == split));
    (fleet, other)
}

/// Where node b of `dir` keeps its copy of the shard.
fn place_of_the_copy(dir: &std::path::Path) -> PathBuf {
    let root = collection_root(&dir.join("b-data"), "").unwrap();
    root.join("shards").join("s0")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_replica_of_a_split_shard_leaves_its_node() {
    let dir = tempdir("split-left-copy");
    let (fleet, other) = copy_beside_a_split(&dir).await;
    let want = signature(&fleet.coordinator).await;

    fleet.agent.run_once().await.unwrap();
    other.run_once().await.unwrap();
    let mut copies = other.shard_ids();
    copies.sort();
    assert_eq!(copies, ["s0", "s0-0", "s0-1"], "until these are ready");
    assert!(place_of_the_copy(&dir).exists());
    reconcile(&fleet.control_addr).await;
    other.run_once().await.unwrap();
    copies = other.shard_ids();
    copies.sort();
    assert_eq!(copies, ["s0-0", "s0-1"]);
    assert!(!place_of_the_copy(&dir).exists());
    assert_eq!(other.report_all().await, Ok(2));
    let plan = reconcile(&fleet.control_addr).await;
    assert_eq!(plan.actions, []);
    assert_eq!(plan.replicas.len(), 4);
    assert!(plan.replicas.iter().all(|r| r.shard_id != "s0" && r.ready));
    let routes = fleet.coordinator.current_topology_routes();
    assert_eq!(routes.len(), 2);
    assert!(routes.iter().all(|route| route.replica.is_some()));
    assert_eq!(signature(&fleet.coordinator).await, want);
}

/// The node that built the children is lost before the other one has copied
/// them, so what that one holds of the split shard is all there is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_replica_of_a_split_shard_outlives_the_node_of_its_children() {
    let dir = tempdir("split-left-copy-alone");
    let (fleet, other) = copy_beside_a_split(&dir).await;
    fleet.agent.run_once().await.unwrap();
    fleet.agent.stop();
    for _ in 0..2 {
        reconcile(&fleet.control_addr).await;
        other.run_once().await.unwrap_err();
    }
    assert!(place_of_the_copy(&dir).exists());
    let copy = other.shard_addr("s0").expect("the node serves its copy");
    let health = client(&copy).await.health(HealthRequest {}).await.unwrap();
    assert_eq!(health.into_inner().num_vectors, DOCS as u64);
}
