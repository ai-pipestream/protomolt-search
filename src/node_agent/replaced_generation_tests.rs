//! Copies of a replaced shard whose generation is above the replaced one: a
//! disk restored from before a compaction, or an image and a compaction before
//! the split. The plan has no record of a shard with that name, range and
//! first id, so the copy is the replaced one, and closes and goes.
use super::lifecycle_tests::channel_to;
use super::moves_tests::{lose, on_record_as_primary};
use super::split::retry_tests::{add_rows, agent_with, directory, filled, shard_config};
use super::state::PlacedShard;
use super::takeover_tests::{seal_at, texts_at};
use super::{NodeAgent, ServedShard};
use crate::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use crate::harness::serve_node;
use crate::http2::Channel;
use crate::node::NodeServiceImpl;
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{
    ClusterPlan, CompactShardRequest, FlushRequest, GetClusterPlanRequest, PlacementActionKind,
    ReconcileClusterRequest,
};
use serde_json::{json, Value};

type Control = ClusterControlClient<Channel>;

fn with_split(backup: &str, node: &str) -> String {
    let mut state: Value = serde_json::from_str(backup).unwrap();
    let id = state["next_action"].as_u64().unwrap();
    state["next_action"] = json!(id + 1);
    let record = state["replicas"]
        .as_object()
        .unwrap()
        .values()
        .find(|it| it["shard_id"] == "s0" && it["node_id"] == node)
        .unwrap()
        .clone();
    let generation = record["generation"].as_u64().unwrap();
    let mebi = 1u64 << 20;
    state["actions"].as_array_mut().unwrap().push(json!({
        "action_id": id, "kind": PlacementActionKind::SplitShard as i32, "shard_id": "s0", "peer_shard_id": "", "peer_source_generation": 0,
        "source_node_id": node, "target_node_id": node, "source_generation": generation, "target_generation": generation + 1,
        "hash_lo": 0, "hash_hi": u64::MAX, "reason": "the shard is large", "child_slot_ranges": [[mebi, 2 * mebi], [2 * mebi, 3 * mebi]],
    }));
    state.to_string()
}

async fn take(agent: &NodeAgent, key: &str) -> Result<(), String> {
    let addr = agent.shard_addr("s0").ok_or("no s0 here")?;
    add_rows(&addr, &[key.to_string()])
        .await
        .map_err(|e| e.message().to_string())
}

async fn plan(control: &Control) -> ClusterPlan {
    control
        .clone()
        .get_cluster_plan(GetClusterPlanRequest::default())
        .await
        .unwrap()
        .into_inner()
}

async fn rounds(agents: &[&NodeAgent], n: usize) {
    for _ in 0..n {
        for agent in agents {
            let _ = agent.register().await;
            let _ = agent.lead_once().await;
            let _ = agent.run_once().await;
            let _ = agent.report_all().await;
        }
    }
}

async fn compact(agent: &NodeAgent) {
    let mut client = NodeServiceClient::connect(agent.shard_addr("s0").unwrap())
        .await
        .unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    client
        .compact_shard(CompactShardRequest::default())
        .await
        .unwrap();
}

pub(super) fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for it in std::fs::read_dir(from).unwrap() {
        let it = it.unwrap();
        let to = to.join(it.file_name());
        if it.file_type().unwrap().is_dir() {
            copy_dir(&it.path(), &to)
        } else {
            std::fs::copy(it.path(), to).unwrap();
        }
    }
}

struct Two {
    dir: std::path::PathBuf,
    clock: DurableControlPlane,
    channel: Channel,
    control: Control,
    a: NodeAgent,
    c: NodeAgent,
}

/// `a` has the configured shard s0, compacted `times`; `c` a copy of it.
async fn two(tag: &str, times: usize) -> Two {
    let dir = directory(tag);
    let (node, a_addr, _server) = filled(dir.join("a")).await;
    std::fs::create_dir_all(dir.join("old")).unwrap();
    for it in std::fs::read_dir(&dir).unwrap() {
        let it = it.unwrap();
        let name = it.file_name().into_string().unwrap();
        let to = dir.join("old").join(&name);
        if name == "old" {
            continue;
        }
        if it.file_type().unwrap().is_dir() {
            copy_dir(&it.path(), &to)
        } else {
            std::fs::copy(it.path(), to).unwrap();
        }
    }
    let shard = ServedShard::configured("s0", node, a_addr, Some((0, u64::MAX)));
    let clock = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        split_rows: u64::MAX,
        compact_segments: u32::MAX,
        merge_rows: 0,
        ..Default::default()
    })
    .with_a_still_clock();
    let channel = channel_to(ClusterControlService::new(clock.clone()).into_server(1 << 20));
    let control = ClusterControlClient::new(channel.clone());
    let a = agent_with(&dir.join("a-node"), "a", "http://plane", vec![shard]);
    let c = agent_with(&dir.join("c-node"), "c", "http://plane", Vec::new());
    for agent in [&a, &c] {
        *agent.inner.control.lock().unwrap() = Some(control.clone());
        agent.register().await.unwrap();
    }
    a.report_all().await.unwrap();
    for _ in 0..times {
        compact(&a).await;
    }
    a.report_all().await.unwrap();
    rounds(&[&a, &c], 3).await;
    Two {
        dir,
        clock,
        channel,
        control,
        a,
        c,
    }
}

async fn split_at(it: &Two, agent: &NodeAgent) {
    let _ = agent.report_all().await;
    it.clock
        .restore(&with_split(&it.clock.backup(), agent.node_id()));
    rounds(&[agent], 4).await;
    assert!(
        plan(&it.control)
            .await
            .replaced_shards
            .iter()
            .any(|it| it.shard_id == "s0"),
        "no split"
    );
}

async fn ends(it: &Two, back: &NodeAgent, other: &NodeAgent) {
    rounds(&[back, other], 6).await;
    let late = take(back, "late").await;
    let _ = it
        .control
        .clone()
        .reconcile_cluster(ReconcileClusterRequest::default())
        .await;
    back.stop();
    other.stop();
    let _ = (&it.channel, &it.dir);
    assert!(late.is_err(), "it confirms rows that no search reads");
    assert!(
        !back.shard_ids().contains(&"s0".to_string()),
        "the copy never goes"
    );
}

/// The copy at `c` is from after a compaction. `a` is lost, `c` leads, and is lost; `a`'s disk is
/// restored from a backup from before the compaction, an operator makes it the primary, it splits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backup_from_before_a_compaction_leads_and_splits() {
    backup_leads("gen-backup", 1, "a").await;
}
async fn backup_leads(tag: &str, times: usize, name: &str) {
    let it = two(tag, times).await;
    lose(&it.clock, &it.a, &[&it.c]).await;
    rounds(&[&it.c], 1).await;
    it.c.report_all().await.unwrap();
    lose(&it.clock, &it.c, &[]).await;
    let node =
        NodeServiceImpl::open(shard_config(Some(it.dir.join("old").join("a"))), None).unwrap();
    let (addr, _s) = serve_node(node.clone()).await;
    let a = agent_with(
        &it.dir.join("a2-node"),
        name,
        "http://plane",
        vec![ServedShard::configured(
            "s0",
            node,
            addr,
            Some((0, u64::MAX)),
        )],
    );
    *a.inner.control.lock().unwrap() = Some(it.control.clone());
    a.register().await.unwrap();
    let _ = a.report_all().await;
    on_record_as_primary(&mut it.control.clone(), "s0", name).await;
    rounds(&[&a], 1).await;
    split_at(&it, &a).await;
    if name == "a" {
        ends(&it, &it.c, &a).await
    } else {
        ends(&it, &it.a, &a).await
    }
}

/// `a` follows `c` and gets its image, is made the primary again, is compacted and splits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_image_and_a_compaction_before_the_split() {
    for times in [1, 2, 3] {
        let it = two(&format!("gen-image-{times}"), times).await;
        lose(&it.clock, &it.a, &[&it.c]).await;
        rounds(&[&it.c], 1).await;
        rounds(&[&it.a, &it.c], 4).await;
        rounds(&[&it.a, &it.c], 2).await;
        lose(&it.clock, &it.c, &[&it.a]).await;
        on_record_as_primary(&mut it.control.clone(), "s0", "a").await;
        rounds(&[&it.a], 1).await;
        compact(&it.a).await;
        split_at(&it, &it.a).await;
        ends(&it, &it.c, &it.a).await;
    }
}

/// `c`, stopped and started again over its files.
async fn c_again(it: &Two) -> NodeAgent {
    // Another test can take the port in between.
    let any_port = |placed: &mut PlacedShard| placed.port = 0;
    it.c.update_placed("s0", any_port).unwrap();
    let shard = it.c.shards().remove("s0").unwrap();
    shard.stop().await;
    let again = NodeAgent::new(it.c.inner.config.clone(), Vec::new());
    *again.inner.control.lock().unwrap() = Some(it.control.clone());
    assert_eq!(again.open_placed().await.unwrap(), ["s0"]);
    again
}

/// The control state and the disk of `a` are restored from one backup, made before a
/// compaction. Since then `c` took the compacted image, led, and took rows. The
/// restored plane splits `a` at generation 0, so it states `s0` as replaced at 0, and
/// `c` stands above that: it is not closed as the replaced shard. No plan names it as
/// the primary, so it confirms no row that no search reads, and keeps those it has.
async fn state_and_disk_from_before_a_compaction(tag: &str, starts_again: bool) {
    let it = two(tag, 0).await;
    let backup = it.clock.backup();
    compact(&it.a).await;
    rounds(&[&it.a, &it.c], 4).await;
    assert_eq!(it.c.placed("s0").unwrap().source_generation, 1);
    lose(&it.clock, &it.a, &[&it.c]).await;
    rounds(&[&it.c], 1).await;
    take(&it.c, "by c").await.unwrap();
    seal_at(&it.c.shard_addr("s0").unwrap()).await;
    it.a.stop();

    it.clock.restore(&backup);
    let index = it.dir.join("old").join("a");
    let node = NodeServiceImpl::open(shard_config(Some(index)), None).unwrap();
    let (addr, _server) = serve_node(node.clone()).await;
    let shard = ServedShard::configured("s0", node, addr, Some((0, u64::MAX)));
    let a = agent_with(&it.dir.join("a2-node"), "a", "http://plane", vec![shard]);
    *a.inner.control.lock().unwrap() = Some(it.control.clone());
    a.register().await.unwrap();
    split_at(&it, &a).await;
    let replaced = plan(&it.control).await.replaced_shards;
    let stated = replaced.iter().find(|it| it.shard_id == "s0").unwrap();
    assert_eq!(stated.generation, 0);

    let c = match starts_again {
        true => c_again(&it).await,
        false => it.c.clone(),
    };
    let refuses = async |when: &str| {
        for _ in 0..4 {
            rounds(&[&c, &a], 1).await;
            let late = take(&c, "late").await;
            assert!(late.is_err(), "{when}: a row that no search reads");
        }
    };
    refuses("under plans older than those it acted on").await;
    for _ in 0..60 {
        a.register().await.unwrap();
        a.report_all().await.unwrap();
    }
    refuses("under newer plans").await;
    let had = texts_at(&c.shard_addr("s0").unwrap()).await;
    assert!(had.iter().any(|it| it.contains("by c")), "{had:?}");
    a.stop();
    c.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_above_a_restored_state_and_disk_takes_no_rows() {
    state_and_disk_from_before_a_compaction("gen-both-old", false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_above_a_restored_state_and_disk_takes_no_rows_after_a_start() {
    state_and_disk_from_before_a_compaction("gen-both-old-start", true).await;
}
