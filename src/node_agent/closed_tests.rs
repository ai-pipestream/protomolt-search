//! A placed shard that does not open leaves the others serving, is
//! closed by name, and keeps its port from the next placement.

use super::placed_tests::{agent, free_port_run, tcp_free};
use super::*;
use crate::pb::{ClusterPlan, ShardReplicaState};
use std::path::Path;

async fn place(agent: &NodeAgent, shard_id: &str) -> u16 {
    let placed = PlacedShard {
        shard_id: shard_id.to_string(),
        ..Default::default()
    };
    let addr = agent.serve_placed(placed).await.unwrap();
    placed::listener_port(&addr).unwrap()
}

fn data_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "node-agent-closed-{label}-{}-{:?}",
        std::process::id(),
        std::time::SystemTime::now()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// `r0`, `r1` and `r2` placed on `base` .. `base + 2`, then the agent
/// stopped with its listeners closed.
async fn three_placed(label: &str) -> (PathBuf, u16) {
    let dir = data_dir(label);
    let base = free_port_run();
    let before = agent(&dir, base, Vec::new());
    for (i, id) in ["r0", "r1", "r2"].into_iter().enumerate() {
        assert_eq!(place(&before, id).await, base + i as u16);
    }
    before.stop();
    for _ in 0..200 {
        if (base..base + 3).all(tcp_free) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    (dir, base)
}

fn shard_dir(dir: &Path, id: &str) -> PathBuf {
    dir.join("unnamed").join("shards").join(id)
}

#[tokio::test]
async fn an_unreadable_record_closes_its_shard_and_the_rest_open() {
    let (dir, base) = three_placed("record").await;
    std::fs::write(shard_dir(&dir, "r1").join("placed.toml"), "not toml [").unwrap();
    let after = agent(&dir, base, Vec::new());
    assert_eq!(after.open_placed().await.unwrap(), ["r0", "r2"]);
    let closed = after.closed_shards();
    assert_eq!(closed.keys().collect::<Vec<_>>(), ["r1"]);
    assert!(closed["r1"].reason.contains("placed.toml"), "{closed:?}");
    assert_eq!(closed["r1"].port, None);
    assert_eq!(after.placed("r2").map(|p| p.port), Some(base + 2));
    after.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn damaged_files_close_the_shard_and_keep_its_port() {
    let (dir, base) = three_placed("files").await;
    let wal = shard_dir(&dir, "r0").join("shard.wal").join("gen-000000");
    std::fs::write(wal.join("manifest.toml"), "garbage").unwrap();
    let after = agent(&dir, base, Vec::new());
    assert_eq!(after.open_placed().await.unwrap(), ["r1", "r2"]);
    let closed = after.closed_shards();
    assert!(closed["r0"].reason.contains("manifest"), "{closed:?}");
    assert_eq!(closed["r0"].port, Some(base));
    // The lowest free port is r0's; the new shard passes over it.
    assert_eq!(place(&after, "r3").await, base + 3);
    after.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_port_the_plan_lists_for_another_shard_is_not_taken() {
    let (dir, base) = three_placed("plan").await;
    // The record names no port, as a corrupt one cannot.
    std::fs::write(shard_dir(&dir, "r0").join("placed.toml"), "not toml [").unwrap();
    let after = agent(&dir, base, Vec::new());
    assert_eq!(after.open_placed().await.unwrap(), ["r1", "r2"]);
    let listed = |id: &str, port: u16| ShardReplicaState {
        shard_id: id.into(),
        node_id: "a".into(),
        addr: format!("http://127.0.0.1:{port}"),
        ..Default::default()
    };
    after.remember_plan_ports(&ClusterPlan {
        replicas: vec![
            listed("r0", base),
            listed("r1", base + 1),
            listed("r4", base + 4),
        ],
        ..Default::default()
    });
    assert_eq!(place(&after, "r3").await, base + 3);
    // The shard the plan places at a port may take it.
    assert_eq!(place(&after, "r4").await, base + 4);
    after.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_dangling_link_closes_its_shard() {
    let (dir, base) = three_placed("link").await;
    let moved = dir.with_extension("elsewhere");
    std::fs::rename(shard_dir(&dir, "r1"), &moved).unwrap();
    std::os::unix::fs::symlink(dir.join("not-mounted"), shard_dir(&dir, "r1")).unwrap();
    let after = agent(&dir, base, Vec::new());
    assert_eq!(after.open_placed().await.unwrap(), ["r0", "r2"]);
    let closed = after.closed_shards();
    assert!(closed["r1"].reason.contains("cannot be read"), "{closed:?}");
    after.stop();
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&moved);
}

#[tokio::test]
async fn a_whole_directory_cause_opens_nothing() {
    let (dir, base) = three_placed("whole").await;
    std::fs::write(dir.join("unnamed").join("shards").join("stray"), "x").unwrap();
    let after = agent(&dir, base, Vec::new());
    let error = after.open_placed().await.unwrap_err();
    assert!(error.contains("not a directory"), "{error}");
    assert!(after.shard_ids().is_empty());
    let (_, rx) = tokio::sync::watch::channel(false);
    assert_eq!(after.start(rx).err(), Some(error));
    let _ = std::fs::remove_dir_all(&dir);
}
