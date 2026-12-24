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

async fn reconcile_collection(addr: &str, collection: &str) -> ClusterPlan {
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

/// The source shard of `collection`, loaded and flushed, behind a plane
/// that plans its split, and an agent over the shared data directory.
async fn split_ready(
    dir: &std::path::Path,
    data_dir: &std::path::Path,
    collection: &str,
) -> (NodeAgent, CoordinatorServiceImpl, String) {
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
    let configured = ServedShard::configured("s0", node, addr, Some((0, u64::MAX)));
    let agent = NodeAgent::new(config, vec![configured]);
    agent.register().await.unwrap();
    assert_eq!(agent.report_all().await.unwrap(), 1);
    let plan = reconcile_collection(&control, collection).await;
    assert!(plan
        .actions
        .iter()
        .any(|a| a.kind == PlacementActionKind::SplitShard as i32 && a.shard_id == "s0"));
    (agent, coordinator, control)
}

async fn control_for(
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
        let (agent, coordinator, control) = split_ready(&dir, &data_dir, collection).await;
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
