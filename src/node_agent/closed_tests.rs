//! One placed shard that does not open leaves the others serving. The plane
//! hears of it by name, and its files stay as they are.

use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::net::TcpListener;
use tonic::transport::Channel;

use super::lifecycle_tests::{agent_over, channel_to, ScriptedPlane};
use super::placed_tests::{agent, data_dir, free_port_run, tcp_free};
use super::ports::listener_port;
use super::{NodeAgent, NodeAgentConfig, PlacedShard};
use crate::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::cluster_control_server::ClusterControlServer;
use crate::pb::{GetClusterPlanRequest, ShardReplicaRole, ShardReplicaState};

const SHARDS: [&str; 3] = ["r0", "r1", "r2"];

/// The `nth` of [`SHARDS`], which share the hash space and the ids.
fn nth_shard(nth: usize) -> PlacedShard {
    let third = u64::MAX / 3;
    let first = nth as u64;
    PlacedShard {
        shard_id: SHARDS[nth].into(),
        hash_lo: first * third + first.min(1),
        hash_hi: (first + 1) * third,
        slot_offset: first << 20,
        slot_limit: Some((first + 1) << 20),
        ready: true,
        ..Default::default()
    }
}

pub(super) async fn place(agent: &NodeAgent, placed: PlacedShard) -> Result<u16, String> {
    let addr = agent.serve_placed(placed).await?;
    Ok(listener_port(&addr).unwrap())
}

pub(super) fn another(shard_id: &str) -> PlacedShard {
    PlacedShard {
        shard_id: shard_id.into(),
        ..Default::default()
    }
}

/// An agent that placed [`SHARDS`] on `base` and the two ports above, and has
/// stopped.
pub(super) async fn stopped_with_three(dir: &Path, base: u16) -> NodeAgentConfig {
    let before = agent(dir, base, Vec::new());
    for (nth, port) in (base..base + 3).enumerate() {
        assert_eq!(place(&before, nth_shard(nth)).await, Ok(port));
    }
    before.stop();
    until("the ports are free", || {
        (base..base + 3).all(tcp_free).then_some(())
    })
    .await;
    before.inner.config.clone()
}

/// What `look` finds, as soon as it does. Other tasks bring it about.
pub(super) async fn until<T>(what: &str, look: impl Fn() -> Option<T>) -> T {
    for _ in 0..3_000 {
        if let Some(found) = look() {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting until {what}");
}

pub(super) fn over(channel: Channel, config: NodeAgentConfig) -> NodeAgent {
    let agent = NodeAgent::new(config, Vec::new());
    agent.inner.grants.stand_still();
    *agent.inner.control.lock().unwrap() = Some(ClusterControlClient::new(channel));
    agent
}

/// The shards that are ready, and those that are closed with why.
type Seen = (Vec<String>, Vec<(String, String)>);

/// The plan has what `is_it` looks for within half a minute.
async fn until_the_plane_sees(channel: &Channel, is_it: impl Fn(&Seen) -> bool) -> Seen {
    for _ in 0..3_000 {
        let seen = seen_by_the_plane(channel).await;
        if is_it(&seen) {
            return seen;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the plane sees {:?}", seen_by_the_plane(channel).await);
}

async fn seen_by_the_plane(channel: &Channel) -> Seen {
    let mut control = ClusterControlClient::new(channel.clone());
    let plan = control.get_cluster_plan(GetClusterPlanRequest::default());
    let copies = plan.await.unwrap().into_inner().replicas;
    let is_primary = |it: &ShardReplicaState| it.role() == ShardReplicaRole::Primary;
    assert!(copies.iter().all(is_primary), "{copies:?}");
    let (ready, closed): (Vec<_>, Vec<_>) = copies.into_iter().partition(|it| it.ready);
    let closed = closed.into_iter().map(|it| (it.shard_id, it.closed));
    (
        ready.into_iter().map(|it| it.shard_id).collect(),
        closed.collect(),
    )
}

/// The node starts while something else has the port of its second shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_whose_port_is_taken_is_named_and_opens_once_it_is_free() {
    let dir = data_dir("closed-port");
    let base = free_port_run();
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 1,
        merge_rows: 0,
        ..Default::default()
    })
    .with_a_still_clock();
    let channel = channel_to(ClusterControlService::new(plane).into_server(1 << 20));
    let config = stopped_with_three(&dir, base).await;
    let first = over(channel.clone(), config.clone());
    first.open_placed().await.unwrap();
    first.register().await.unwrap();
    assert_eq!(first.report_all().await, Ok(3));
    let mut control = ClusterControlClient::new(channel.clone());
    for shard in SHARDS {
        super::moves_tests::on_record_as_primary(&mut control, shard, "a").await;
    }
    let all = SHARDS.map(String::from).to_vec();
    assert_eq!(seen_by_the_plane(&channel).await, (all.clone(), vec![]));
    first.stop();
    let foreign = until("the second port is free", || {
        std::net::TcpListener::bind(("127.0.0.1", base + 1)).ok()
    })
    .await;
    until("the others are", || {
        (tcp_free(base) && tcp_free(base + 2)).then_some(())
    })
    .await;

    let config = NodeAgentConfig {
        reconcile_ms: 100,
        // Only what happens to a shard brings on another report.
        report_ms: 3_600_000,
        ..config
    };
    let second = over(channel.clone(), config);
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let loops = second.start(shutdown).unwrap();
    let one_is_closed = |seen: &Seen| !seen.1.is_empty();
    let (ready, closed) = until_the_plane_sees(&channel, one_is_closed).await;
    assert_eq!(ready, ["r0", "r2"]);
    assert_eq!(second.shard_ids(), ["r0", "r2"]);
    let [(shard_id, reason)] = &closed[..] else {
        panic!("{closed:?}");
    };
    assert_eq!(shard_id, "r1");
    assert!(reason.contains(&format!(":{}", base + 1)), "{reason}");
    drop(foreign);
    until_the_plane_sees(&channel, |seen| *seen == (all.clone(), vec![])).await;
    assert_eq!(second.placed("r1").unwrap().port, base + 1);
    assert!(second.closed_shards().is_empty());
    stop.send(true).unwrap();
    for ended in loops {
        ended.await.unwrap();
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// What is wrong with the second shard, what its reason names, and whether the
/// agent opens it as soon as that is put right.
type Fault = (fn(&Path), &'static str, bool);

fn faults() -> [Fault; 7] {
    [
        (
            |dir| std::fs::write(dir.join("placed.toml"), "not toml [").unwrap(),
            "parse",
            true,
        ),
        (
            |dir| std::os::unix::fs::symlink("/not-mounted/r1", replaced(dir)).unwrap(),
            "cannot be read",
            true,
        ),
        (
            |dir| std::fs::write(replaced(dir), "").unwrap(),
            "is not a directory",
            true,
        ),
        (
            |dir| rewrite(dir, |placed| placed.collection = "films".into()),
            "names collection \"films\"",
            true,
        ),
        (
            |dir| rewrite(dir, |placed| placed.shard_id = "r9".into()),
            "names shard \"r9\"",
            true,
        ),
        (
            |dir| rewrite(dir, |placed| placed.slot_limit = Some(placed.slot_offset)),
            "slot",
            false,
        ),
        (
            |dir| {
                let manifest = dir.join("shard.wal/gen-000000/manifest.toml");
                std::fs::write(manifest, "garbage").unwrap();
            },
            "manifest",
            false,
        ),
    ]
}

/// `dir`, emptied and gone, for something else to take its place.
fn replaced(dir: &Path) -> PathBuf {
    std::fs::remove_dir_all(dir).unwrap();
    dir.to_path_buf()
}

fn rewrite(dir: &Path, change: fn(&mut PlacedShard)) {
    let mut placed = PlacedShard::load(dir).unwrap().unwrap();
    change(&mut placed);
    placed.write(dir).unwrap();
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());
        match entry.file_type().unwrap().is_dir() {
            true => copy_dir(&entry.path(), &to),
            false => drop(std::fs::copy(entry.path(), to).unwrap()),
        }
    }
}

#[tokio::test]
async fn what_is_wrong_with_one_shard_leaves_the_others_open() {
    let dir = data_dir("closed-one");
    let base = free_port_run();
    let config = stopped_with_three(&dir, base).await;
    let place_of = |shard_id: &str| dir.join("unnamed/shards").join(shard_id);
    let whole = data_dir("closed-one-whole");
    copy_dir(&place_of("r1"), &whole);
    for (nth, (arrange, named, is_retried)) in faults().into_iter().enumerate() {
        arrange(&place_of("r1"));
        let agent = NodeAgent::new(config.clone(), Vec::new());
        assert_eq!(
            agent.open_placed().await,
            Ok(vec!["r0".into(), "r2".into()])
        );
        let closed = agent.closed_shards();
        assert_eq!(closed.keys().collect::<Vec<_>>(), ["r1"], "{nth}");
        let closed = &closed["r1"];
        assert!(closed.reason.contains(named), "{nth}: {closed:?}");
        assert_eq!(closed.is_retried, is_retried, "{nth}: {closed:?}");
        agent.reopen_closed().await;
        assert_eq!(agent.shard_ids(), ["r0", "r2"], "{nth}");

        // Somebody puts it right.
        let place = place_of("r1");
        let _ = std::fs::remove_file(&place);
        let _ = std::fs::remove_dir_all(&place);
        copy_dir(&whole, &place);
        agent.reopen_closed().await;
        assert_eq!(agent.shard_ids().len(), 2 + usize::from(is_retried));
        assert_eq!(agent.closed_shards().is_empty(), is_retried, "{nth}");
        agent.stop();
        until("the ports are free", || {
            (base..base + 3).all(tcp_free).then_some(())
        })
        .await;
    }
    std::fs::remove_dir_all(&whole).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The port is looked at first: files can take long to open for nothing.
#[tokio::test]
async fn a_damaged_shard_whose_port_is_taken_waits_for_the_port() {
    let dir = data_dir("closed-both");
    let base = free_port_run();
    let config = stopped_with_three(&dir, base).await;
    let manifest = dir.join("unnamed/shards/r1/shard.wal/gen-000000/manifest.toml");
    std::fs::write(manifest, "garbage").unwrap();
    let foreign = std::net::TcpListener::bind(("127.0.0.1", base + 1)).unwrap();
    let agent = NodeAgent::new(config, Vec::new());
    agent.open_placed().await.unwrap();
    let closed = &agent.closed_shards()["r1"];
    let port = format!(":{}", base + 1);
    assert!(
        closed.is_retried && closed.reason.contains(&port),
        "{closed:?}"
    );
    crate::listener::end_listening(&foreign);
    drop(foreign);
    agent.reopen_closed().await;
    let closed = &agent.closed_shards()["r1"];
    let is_damaged = closed.reason.contains("manifest");
    assert!(is_damaged && !closed.is_retried, "{closed:?}");
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Its files can be the only ones with its newest rows, or not be its own.
#[tokio::test]
async fn a_closed_shard_is_neither_replaced_nor_removed() {
    let dir = data_dir("closed-kept");
    let base = free_port_run();
    let config = stopped_with_three(&dir, base).await;
    let record = dir.join("unnamed/shards/r1/placed.toml");
    std::fs::write(&record, "not toml [").unwrap();
    let agent = NodeAgent::new(config, Vec::new());
    agent.open_placed().await.unwrap();
    let error = place(&agent, another("r1")).await.unwrap_err();
    assert!(error.contains("left alone"), "{error}");
    let error = agent.drop_placed("r1").await.unwrap_err();
    assert!(error.contains("left alone"), "{error}");
    assert_eq!(std::fs::read_to_string(&record).unwrap(), "not toml [");
    // Somebody takes them away, and it is as if it had never been there.
    std::fs::remove_dir_all(record.parent().unwrap()).unwrap();
    agent.reopen_closed().await;
    assert!(agent.closed_shards().is_empty());
    assert_eq!(agent.drop_placed("r1").await, Ok(None));
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// No shard can be opened, so the node does not start and says why.
#[tokio::test]
async fn a_shards_directory_that_cannot_be_read_fails_the_start() {
    let plane = ScriptedPlane::new(0, &[15_000]);
    let channel = channel_to(ClusterControlServer::new(plane));
    let agent = agent_over(channel, "closed-start");
    let shards = agent.root().unwrap().join("shards");
    std::fs::create_dir_all(shards.parent().unwrap()).unwrap();
    std::fs::write(&shards, "").unwrap();
    let (_stop, shutdown) = tokio::sync::watch::channel(false);
    let error = agent.start(shutdown.clone()).unwrap_err();
    assert!(error.contains(&shards.display().to_string()), "{error}");
    std::fs::remove_file(&shards).unwrap();
    std::os::unix::fs::symlink("/not-mounted/shards", &shards).unwrap();
    let error = agent.start(shutdown).unwrap_err();
    assert!(error.contains(&shards.display().to_string()), "{error}");
    assert!(agent.lease().is_none());
    std::fs::remove_dir_all(&agent.inner.config.data_dir).unwrap();
}

/// The files of a node's shards do not depend on the plane.
#[tokio::test]
async fn the_shards_are_served_while_the_plane_is_away() {
    let mut plane = ScriptedPlane::new(0, &[15_000]);
    plane.unavailable = usize::MAX;
    let channel = channel_to(ClusterControlServer::new(plane));
    let agent = agent_over(channel, "closed-no-plane");
    agent.serve_placed(another("r0")).await.unwrap();
    let port = agent.placed("r0").unwrap().port;
    agent.stop();
    until("its port is free", || tcp_free(port).then_some(())).await;
    let again = NodeAgent::new(agent.inner.config.clone(), Vec::new());
    *again.inner.control.lock().unwrap() = agent.inner.control.lock().unwrap().clone();
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let loops = again.start(shutdown).unwrap();
    until("the shard is served", || again.shard_addr("r0")).await;
    assert!(again.lease().is_none());
    // Its listener goes with the node.
    stop.send(true).unwrap();
    for ended in loops {
        ended.await.unwrap();
    }
    until("its port is free", || tcp_free(port).then_some(())).await;
    drop(TcpListener::bind(("127.0.0.1", port)).await.unwrap());
    std::fs::remove_dir_all(&agent.inner.config.data_dir).unwrap();
}

/// A child process that starts has the listeners of its parent for a moment, also
/// after the parent has closed them.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_node_opens_its_shards_again_while_a_child_still_has_their_listeners() {
    let dir = data_dir("shared-listeners");
    let base = free_port_run();
    let config = stopped_with_three(&dir, base).await;
    let before = NodeAgent::new(config.clone(), Vec::new());
    assert_eq!(before.open_placed().await.unwrap(), SHARDS);
    let ports = base..base + 3;
    let shared: Vec<_> = ports.map(crate::test_support::share_listener).collect();
    let served = std::mem::take(&mut *before.shards());
    for shard in served.into_values() {
        shard.stop().await;
    }

    let after = NodeAgent::new(config, Vec::new());
    assert_eq!(after.open_placed().await.unwrap(), SHARDS);
    drop(shared);
    after.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}
