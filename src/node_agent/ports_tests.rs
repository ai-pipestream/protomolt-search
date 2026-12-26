//! A new shard gets a port that no route leads to for another shard.

use super::closed_tests::{another, over, place, stopped_with_three, until};
use super::lifecycle_tests::{channel_to, ScriptedPlane};
use super::placed_tests::{agent, data_dir, free_port_run, tcp_free};
use super::{NodeAgent, NodeAgentConfig, PlacedShard};
use crate::pb::cluster_control_server::ClusterControlServer;
use crate::pb::{ClusterPlan, ShardReplicaState};

/// Routes lead to the port that a closed shard had. Its record names it, and if
/// that cannot be read, the plan does.
#[tokio::test]
async fn a_new_shard_does_not_get_the_port_of_a_closed_one() {
    let dir = data_dir("closed-ports");
    let base = free_port_run();
    let config = stopped_with_three(&dir, base).await;
    let shards = dir.join("unnamed/shards");
    std::fs::write(shards.join("r0/shard.wal/gen-000000/manifest.toml"), "").unwrap();
    std::fs::write(shards.join("r1/placed.toml"), "not toml [").unwrap();
    let plane = ScriptedPlane::new(0, &[15_000]);
    let plans = plane.plans.clone();
    let channel = channel_to(ClusterControlServer::new(plane));
    let agent = over(channel, config);
    assert_eq!(agent.open_placed().await, Ok(vec!["r2".into()]));
    let listed = |shard_id: &str, node_id: &str, port: u16| ShardReplicaState {
        shard_id: shard_id.into(),
        node_id: node_id.into(),
        addr: format!("http://127.0.0.1:{port}"),
        ..Default::default()
    };
    plans.lock().unwrap().push_back(ClusterPlan {
        replicas: vec![
            listed("r1", "a", base + 1),
            listed("r3", "a", base + 3),
            listed("r5", "b", base + 4),
        ],
        ..Default::default()
    });
    agent.plan().await.unwrap();
    // The plan lists the port of a shard for that shard.
    assert_eq!(place(&agent, another("r3")).await, Ok(base + 3));
    // One on another node is no reason to pass over a port of this one.
    assert_eq!(place(&agent, another("r4")).await, Ok(base + 4));
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The agents of two collections share a data directory and the first port, and
/// each opens its shards in its own time.
#[tokio::test]
async fn a_new_shard_does_not_get_the_port_of_another_collections_shard() {
    let dir = data_dir("closed-other-collection");
    let base = free_port_run();
    let config = stopped_with_three(&dir, base).await;
    let books = NodeAgentConfig {
        collection: "books".into(),
        ..config.clone()
    };
    let books = NodeAgent::new(books, Vec::new());
    let placed = PlacedShard {
        collection: "books".into(),
        ..another("s0")
    };
    assert_eq!(place(&books, placed).await, Ok(base + 3));
    let unnamed = NodeAgent::new(config, Vec::new());
    assert_eq!(unnamed.open_placed().await.map(|it| it.len()), Ok(3));
    books.stop();
    until("its port is free", || tcp_free(base + 3).then_some(())).await;
    assert_eq!(place(&unnamed, another("r3")).await, Ok(base + 4));
    unnamed.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The system chooses the port then, and does not know what a route leads to.
#[tokio::test]
async fn a_port_that_the_system_offers_is_passed_over_if_it_is_taken() {
    let dir = data_dir("closed-any-port");
    let agent = agent(&dir, 0, Vec::new());
    // Four in five of all ports.
    let taken = |port: &u16| !port.is_multiple_of(5);
    let copies = (1..=u16::MAX).filter(taken).map(|port| ShardReplicaState {
        shard_id: "closed".into(),
        node_id: "a".into(),
        addr: format!("http://127.0.0.1:{port}"),
        ..Default::default()
    });
    agent.remember_plan_ports(&ClusterPlan {
        replicas: copies.collect(),
        ..Default::default()
    });
    for shard_id in ["r0", "r1", "r2", "r3", "r4"] {
        let port = place(&agent, another(shard_id)).await.unwrap();
        assert!(!taken(&port), "{port}");
    }
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}
