//! `SPLIT_SHARD` of a shard with a replica: the other node removes its copy of
//! the shard and gets copies of the children.

use super::sub_range::{fleet_under, open_shard};
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_replica_of_a_split_shard_leaves_its_node() {
    let dir = tempdir("split-left-copy");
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
    let fleet = fleet_under(&dir, vec![shard], &[(0, u64::MAX)], policy).await;
    let config = NodeAgentConfig {
        node_id: "b".to_string(),
        failure_domain: "rack-b".to_string(),
        data_dir: dir.join("b-data"),
        ..agent_config(&dir, &fleet.control_addr, "http://127.0.0.1:1")
    };
    let other = NodeAgent::new(config, Vec::new());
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
    let want = signature(&fleet.coordinator).await;

    fleet.agent.run_once().await.unwrap();
    other.run_once().await.unwrap();
    let mut copies = other.shard_ids();
    copies.sort();
    assert_eq!(copies, ["s0-0", "s0-1"]);
    assert!(!dir.join("b-data").join("s0").exists());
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
