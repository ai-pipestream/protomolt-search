//! `SPLIT_SHARD` of a shard of one id in three collections at once on
//! one data directory: each split builds under its own collection's
//! root, so none reads or writes another's staging, and each keeps its
//! scores. Each collection has its own plane, as a fleet would.

use super::*;

const COLLECTIONS: [&str; 3] = ["books", "films", ""];

fn collection_shard(index_path: PathBuf, collection: &str) -> NodeConfig {
    NodeConfig {
        collection: collection.to_string(),
        ..shard_config(index_path)
    }
}

pub(super) async fn reconcile_collection(addr: &str, collection: &str) -> ClusterPlan {
    ClusterControlClient::connect(addr.to_string())
        .await
        .unwrap()
        .reconcile_cluster(ReconcileClusterRequest {
            dry_run: false,
            collection: collection.to_string(),
        })
        .await
        .unwrap()
        .into_inner()
}

/// A source shard behind a plane that plans its split.
pub(super) struct Ready {
    pub(super) agent: NodeAgent,
    pub(super) coordinator: CoordinatorServiceImpl,
    pub(super) control: String,
    /// What a restarted agent is built from.
    config: NodeAgentConfig,
    node: NodeServiceImpl,
    pub(super) addr: String,
}

impl Ready {
    /// A new agent over the same source and data directory, as after a
    /// restart of the node.
    pub(super) fn agent_again(&self) -> NodeAgent {
        let source = ServedShard::configured(
            "s0",
            self.node.clone(),
            self.addr.clone(),
            Some((0, u64::MAX)),
        );
        let agent = NodeAgent::new(self.config.clone(), vec![source]);
        crate::common::fixed_disk(&agent);
        agent
    }
}

/// The source shard of `collection`, loaded and flushed, behind a plane
/// that plans its split, and an agent over the shared data directory.
pub(super) async fn split_ready(
    dir: &std::path::Path,
    data_dir: &std::path::Path,
    collection: &str,
) -> Ready {
    let node =
        NodeServiceImpl::open(collection_shard(dir.join("shard"), collection), None).unwrap();
    let (addr, _handle) = serve_node(node.clone()).await;
    let corpus = unit_vectors(2_000, DIM, 0xCA11_0001);
    let (shift, scale) = fit_calibration(DIM, BIT_WIDTH, &corpus);
    client(&addr)
        .await
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, BIT_WIDTH, &shift, &scale,
        ))
        .await
        .unwrap();
    for i in 0..DOCS {
        ingest_keyed(&addr, i).await.unwrap();
    }
    client(&addr).await.flush(FlushRequest {}).await.unwrap();
    let coordinator = CoordinatorServiceImpl::new(vec![addr.clone()])
        .with_collection(collection)
        .with_bm25(
            Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            Default::default(),
        )
        .with_topology_generation(1)
        .with_hot_topology(vec![Some((0, u64::MAX))])
        .unwrap();
    let control = control_for(dir, collection, &coordinator).await;
    let config = NodeAgentConfig {
        collection: collection.to_string(),
        data_dir: data_dir.to_path_buf(),
        template: collection_shard(PathBuf::new(), collection),
        ..agent_config(dir, &control, &addr)
    };
    let source = ServedShard::configured("s0", node.clone(), addr.clone(), Some((0, u64::MAX)));
    let agent = NodeAgent::new(config.clone(), vec![source]);
    crate::common::fixed_disk(&agent);
    agent.register().await.unwrap();
    assert_eq!(agent.report_all().await.unwrap(), 1);
    let plan = reconcile_collection(&control, collection).await;
    assert!(plan
        .actions
        .iter()
        .any(|a| a.kind == PlacementActionKind::SplitShard as i32 && a.shard_id == "s0"));
    Ready {
        agent,
        coordinator,
        control,
        config,
        node,
        addr,
    }
}

pub(super) async fn control_for(
    dir: &std::path::Path,
    collection: &str,
    coordinator: &CoordinatorServiceImpl,
) -> String {
    let policy = ControlPolicy {
        lease_ms: 60_000,
        replication_factor: 1,
        split_rows: 35,
        merge_rows: 0,
        compact_segments: u32::MAX,
        compact_tombstone_ppm: 1_000_000,
        history_limit: 8,
    };
    let plane = DurableControlPlane::open(dir.join("control.json"), policy).unwrap();
    let plane = if collection.is_empty() {
        plane
    } else {
        plane.with_collection(collection).unwrap()
    };
    plane
        .bootstrap_topology(1, &coordinator.current_topology_routes())
        .unwrap();
    serve_control(ClusterControlService::new(plane).with_coordinator(coordinator.clone())).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn collections_split_a_shard_of_one_id_on_one_node_at_once() {
    let root = tempdir("split-collections");
    let data_dir = root.join("a-data");
    let mut ready = Vec::new();
    for (i, collection) in COLLECTIONS.iter().enumerate() {
        let dir = root.join(format!("c{i}"));
        std::fs::create_dir_all(&dir).unwrap();
        let Ready {
            agent,
            coordinator,
            control,
            ..
        } = split_ready(&dir, &data_dir, collection).await;
        let want = signature(&coordinator).await;
        ready.push((collection, agent, coordinator, control, want));
    }
    // The three builds run at once over the one data directory.
    let (a, b, c) = tokio::join!(
        ready[0].1.run_once(),
        ready[1].1.run_once(),
        ready[2].1.run_once()
    );
    for result in [a, b, c] {
        result.unwrap();
    }
    for (collection, agent, coordinator, control, want) in &ready {
        let completed = agent
            .stats()
            .splits_completed
            .load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(completed, 1, "{collection:?}");
        assert_eq!(
            &signature(coordinator).await,
            want,
            "{collection:?}: scores moved"
        );
        let mut served = agent.shard_ids();
        served.sort();
        assert_eq!(served, ["s0-0", "s0-1"], "{collection:?}");
        let plan = reconcile_collection(control, collection).await;
        assert!(
            plan.replicas.iter().all(|r| r.shard_id != "s0"),
            "{collection:?}"
        );
        agent.stop();
    }
    for collection in COLLECTIONS {
        let base = if collection.is_empty() {
            data_dir.join("unnamed")
        } else {
            data_dir.join("collection").join(collection)
        };
        assert!(base.join("retired/s0").is_file(), "{collection:?}");
        for child in ["s0-0", "s0-1"] {
            assert!(base
                .join("shards")
                .join(child)
                .join("placed.toml")
                .is_file());
        }
    }
}

/// A split cut off right before it completes, with its files put back
/// in the old shared layout: the printed commands, then the documented
/// step for the staging (move it to `<root>/splits/<shard_id>`), and the
/// split finishes with the same scores.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interrupted_split_finishes_after_the_documented_moves() {
    let root = tempdir("split-old-layout");
    let data_dir = root.join("a-data");
    let dir = root.join("c0");
    std::fs::create_dir_all(&dir).unwrap();
    let ready = split_ready(&dir, &data_dir, "books").await;
    let want = signature(&ready.coordinator).await;
    // The node goes away right before the split completes: the hook
    // says it was reached, then never returns.
    let reached = Arc::new(tokio::sync::Notify::new());
    let signal = Arc::clone(&reached);
    let hang = move || -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        signal.notify_one();
        Box::pin(std::future::pending())
    };
    ready.agent.set_before_complete(Some(Arc::new(hang)));
    tokio::select! {
        result = ready.agent.run_once() => panic!("the split ended before the cut: {result:?}"),
        () = reached.notified() => {}
    }
    stop_agent(&ready.agent, &["s0-0", "s0-1"]).await;
    let d = data_dir.display();
    sh(format!(
        "cd '{d}'\nmv collection/books/shards/* .\nmv collection/books/splits/s0 s0.split\n\
         rm -r collection\n"
    ));
    let agent = ready.agent_again();
    let error = agent.open_placed().await.unwrap_err();
    let staging = format!(
        "{}: staging of a split",
        data_dir.join("s0.split").display()
    );
    assert!(error.contains(&staging), "{error}");
    sh(printed_commands(&error));
    sh(format!(
        "cd '{d}'\nmkdir -p collection/books/splits\nmv s0.split collection/books/splits/s0\n"
    ));
    let agent = ready.agent_again();
    let mut opened = agent.open_placed().await.unwrap();
    opened.sort();
    assert_eq!(opened, ["s0-0", "s0-1"]);
    agent.register().await.unwrap();
    let ran = tokio::time::timeout(Duration::from_secs(20), agent.run_once()).await;
    ran.expect("the split goes on").unwrap();
    let completed = agent
        .stats()
        .splits_completed
        .load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(completed, 1);
    assert_eq!(signature(&ready.coordinator).await, want);
    let plan = reconcile_collection(&ready.control, "books").await;
    assert!(plan.replicas.iter().all(|r| r.shard_id != "s0"));
    let rows: u64 = plan.replicas.iter().map(|r| r.rows).sum();
    assert_eq!(rows, DOCS as u64);
    agent.stop();
}

fn sh(commands: impl AsRef<str>) {
    let commands = commands.as_ref();
    let status = std::process::Command::new("/bin/sh")
        .arg("-ec")
        .arg(commands)
        .status()
        .unwrap();
    assert!(status.success(), "{commands}");
}

/// The commands the old-layout error prints.
fn printed_commands(error: &str) -> String {
    let (_, after) = error
        .split_once("With the node stopped, run:\n")
        .expect(error);
    after.split("\n\n").next().unwrap().to_string()
}
