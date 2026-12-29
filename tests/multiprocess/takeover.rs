//! A takeover with nothing driven by hand: the plane and two nodes run as
//! processes with their own loops. Node a leads shard s0, node b holds a copy
//! of it; a's process is killed, and b's copy takes writes on its own, within
//! a few rounds of its agent.

use super::*;
use pipestream_search::pb::cluster_control_client::ClusterControlClient;
use pipestream_search::pb::{
    ClusterPlan, ForcePromoteReplicaRequest, GetClusterPlanRequest, ShardReplicaRole,
};

/// How often the plane reconciles and the agents report and work.
const ROUND_MS: u64 = 250;
/// How long a node's lease is.
const LEASE_MS: u64 = 1_500;
const ROWS: usize = 5;
const QUARTER: u64 = u64::MAX / 4;

/// A node process with configured shard `shard` over `hash_lo..=hash_hi` and
/// slots from `slot_offset`, run by an agent of the plane at `control`.
fn member(dir: &Path, id: &str, port: u16, control: u16, range: (u64, u64, u64)) -> Vec<String> {
    let (hash_lo, hash_hi, slot_offset) = range;
    let mut args = node_args(port, &dir.join(format!("{id}.tv")), slot_offset);
    args.extend([
        format!("--shard-id={id}0"),
        format!("--hash-lo={hash_lo}"),
        format!("--hash-hi={hash_hi}"),
        format!("--slot-limit={}", slot_offset + (1 << 20)),
        "--analysis-addr=native".to_string(),
        format!("--node-id={id}"),
        format!("--control-addr=http://127.0.0.1:{control}"),
        format!("--data-dir={}", dir.join(format!("{id}-data")).display()),
        format!("--node-report-ms={ROUND_MS}"),
        format!("--node-reconcile-ms={ROUND_MS}"),
    ]);
    args
}

async fn plan(control: &mut ClusterControlClient<tonic::transport::Channel>) -> ClusterPlan {
    let request = GetClusterPlanRequest::default();
    control
        .get_cluster_plan(request)
        .await
        .unwrap()
        .into_inner()
}

/// Poll the plan until `holds` is true of it, for at most `secs`.
async fn plan_until(
    control: &mut ClusterControlClient<tonic::transport::Channel>,
    secs: u64,
    what: &str,
    holds: impl Fn(&ClusterPlan) -> bool,
) -> ClusterPlan {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let plan = plan(control).await;
        if holds(&plan) {
            return plan;
        }
        assert!(Instant::now() < deadline, "{what}: {plan:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The copy of s0 on `node`, if the plan has one with `role`.
fn copy_of(plan: &ClusterPlan, node: &str, role: ShardReplicaRole) -> Option<String> {
    let mut copies = plan.replicas.iter();
    let copy = copies.find(|it| it.shard_id == "s0" && it.node_id == node && it.role() == role);
    copy.map(|it| format!("http://{}", it.addr.trim_start_matches("http://")))
}

/// Add the documents `rows` to the shard at `addr`, retrying while it is
/// fenced, for at most `secs`. Returns how long it took.
async fn write_when_open(addr: &str, rows: std::ops::Range<usize>, secs: u64) -> Duration {
    let began = Instant::now();
    let deadline = began + Duration::from_secs(secs);
    loop {
        let documents = rows.clone().map(|row| AddDocumentsRequest {
            text: format!("row {row} of the takeover"),
            analysis: Some(pipestream_search::analyzer::body_spec()),
            ..Default::default()
        });
        let documents: Vec<_> = documents.collect();
        let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
        match client.add_documents(tokio_stream::iter(documents)).await {
            Ok(_) => return began.elapsed(),
            Err(status) => {
                let message = status.message();
                assert!(
                    Instant::now() < deadline,
                    "{addr} never took writes: {message}"
                );
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The plane, node a with s0 placed as a copy that leads, and node b, each a
/// process. `ports` are the plane's, a's, b's and s0's.
fn spawn_cluster(dir: &Path, ports: [u16; 4]) -> [Proc; 3] {
    let [control, a_port, b_port, placed_port] = ports;
    let shard_map = dir.join("shards.toml");
    let map = format!(
        "generation = 1\n[[shards]]\naddr = \"127.0.0.1:{a_port}\"\nhash_lo = 0\nhash_hi = {}\n\
         [[shards]]\naddr = \"127.0.0.1:{b_port}\"\nhash_lo = {}\nhash_hi = {}\n",
        QUARTER,
        QUARTER + 1,
        2 * QUARTER
    );
    std::fs::write(&shard_map, map).unwrap();
    let plane = Proc::spawn_reporting(&[
        "--role=coordinator".into(),
        format!("--coord-listen=127.0.0.1:{control}"),
        format!("--shard-map={}", shard_map.display()),
        format!("--control-state={}", dir.join("control.json").display()),
        "--control-replication-factor=2".into(),
        format!("--control-reconcile-ms={ROUND_MS}"),
        format!("--control-lease-ms={LEASE_MS}"),
    ]);
    let placed = PlacedShard {
        shard_id: "s0".into(),
        hash_lo: 2 * QUARTER + 1,
        hash_hi: u64::MAX,
        slot_offset: 1 << 40,
        slot_limit: Some((1 << 40) + (1 << 20)),
        port: placed_port,
        ready: true,
        leads: true,
        ..Default::default()
    };
    let place = dir.join("a-data/unnamed/shards/s0");
    std::fs::create_dir_all(&place).unwrap();
    placed.write(&place).unwrap();
    let a = Proc::spawn_reporting(
        &member(dir, "a", a_port, control, (0, QUARTER, 0)),
        std::process::Stdio::inherit(),
    );
    let range = (QUARTER + 1, 2 * QUARTER, 1 << 30);
    let b = Proc::spawn_reporting(
        &member(dir, "b", b_port, control, range),
        std::process::Stdio::inherit(),
    );
    [plane, a, b]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promoted_copy_takes_writes_by_itself_after_its_primary_is_killed() {
    let dir = test_dir("takeover");
    let held = [(); 4].map(|_| held_port::hold());
    let [control, a_port, b_port, placed_port] = held.each_ref().map(|held| held.addr.port());
    let [_plane, a, _b] = spawn_cluster(&dir, [control, a_port, b_port, placed_port]);
    wait_ready(&format!("127.0.0.1:{placed_port}")).await;
    let mut control = loop {
        if let Ok(client) =
            ClusterControlClient::connect(format!("http://127.0.0.1:{control}")).await
        {
            break client;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    plan_until(&mut control, 15, "a reports s0", |plan| {
        copy_of(plan, "a", ShardReplicaRole::Replica).is_some()
    })
    .await;
    // No placement action made a's copy, so the plane's record is set by hand
    // once; everything after this runs on the processes' own loops.
    let request = ForcePromoteReplicaRequest {
        shard_id: "s0".into(),
        node_id: "a".into(),
        accept_record_loss: true,
        ..Default::default()
    };
    control.force_promote_replica(request).await.unwrap();
    let a_s0 = format!("http://127.0.0.1:{placed_port}");
    write_when_open(&a_s0, 0..ROWS, 10).await;
    let plan = plan_until(&mut control, 30, "b holds a caught-up copy", |plan| {
        let rows = |node: &str, role| {
            let mut copies = plan.replicas.iter();
            let copy =
                copies.find(|it| it.shard_id == "s0" && it.node_id == node && it.role() == role);
            copy.filter(|it| it.ready).map(|it| it.rows)
        };
        let primary = rows("a", ShardReplicaRole::Primary);
        primary == Some(ROWS as u64) && rows("b", ShardReplicaRole::Replica) == primary
    })
    .await;
    assert!(copy_of(&plan, "b", ShardReplicaRole::Replica).is_some());
    drop(a);
    let plan = plan_until(&mut control, 30, "b takes s0 over", |plan| {
        copy_of(plan, "b", ShardReplicaRole::Primary).is_some()
    })
    .await;
    let b_s0 = copy_of(&plan, "b", ShardReplicaRole::Primary).unwrap();
    // A few rounds of b's agent, and nothing here but the writes themselves.
    let took = write_when_open(&b_s0, ROWS..ROWS + 1, 4 * ROUND_MS / 1_000 + 2).await;
    println!("b's copy took writes {took:?} after the plane published it as primary");
    let mut client = NodeServiceClient::connect(b_s0).await.unwrap();
    let health = client.health(HealthRequest {}).await.unwrap().into_inner();
    assert_eq!(health.document_slots, ROWS as u64 + 1);
    let _ = std::fs::remove_dir_all(&dir);
}
