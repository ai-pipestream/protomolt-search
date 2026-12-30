//! The steps of the bootstrap, each with what has to be true after it.

use std::path::Path;

use tokio::task::JoinHandle;

use super::*;

/// Node A with the shard s0, and a coordinator over it with a durable control
/// plane that publishes its topology into the live coordinator.
pub struct Cluster {
    dir: PathBuf,
    addr_a: String,
    pub coordinator: CoordinatorServiceImpl,
    pub control_addr: String,
}

/// Node A: shard s0, seeded, DOCS rows, flushed.
pub async fn node_a(
    dir: &Path,
) -> (
    NodeServiceImpl,
    String,
    JoinHandle<Result<(), tonic::transport::Error>>,
) {
    let node_a = NodeServiceImpl::open(shard_config(dir.join("a/shard")), None).unwrap();
    let (addr_a, handle_a) = serve_node(node_a.clone()).await;
    let corpus = unit_vectors(2_000, DIM, 0xCA11_0001);
    let (shift, scale) = fit_calibration(DIM, BIT_WIDTH, &corpus);
    client(&addr_a)
        .await
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, BIT_WIDTH, &shift, &scale,
        ))
        .await
        .unwrap();
    ingest_range(&addr_a, 0, DOCS).await;
    flush(&addr_a).await;
    (node_a, addr_a, handle_a)
}

impl Cluster {
    pub async fn over(dir: &Path, addr_a: String) -> Self {
        let coordinator = CoordinatorServiceImpl::new(vec![addr_a.clone()])
            .with_bm25(
                Some(NATIVE_ANALYSIS_BACKEND.to_string()),
                Default::default(),
            )
            .with_topology_generation(1)
            .with_hot_topology(vec![Some((0, u64::MAX))])
            .unwrap();
        let plane = DurableControlPlane::open(
            dir.join("control.json"),
            ControlPolicy {
                lease_ms: 60_000,
                replication_factor: 2,
                split_rows: u64::MAX,
                merge_rows: 0,
                compact_segments: u32::MAX,
                compact_tombstone_ppm: 1_000_000,
                history_limit: 8,
            },
        )
        .unwrap();
        plane
            .bootstrap_topology(1, &coordinator.current_topology_routes())
            .unwrap();
        let control_addr =
            serve_control(ClusterControlService::new(plane).with_coordinator(coordinator.clone()))
                .await;
        Self {
            dir: dir.to_path_buf(),
            addr_a,
            coordinator,
            control_addr,
        }
    }

    /// The agent of a node that has no shard from its configuration.
    pub fn agent(&self, node_id: &str, port: u16) -> NodeAgent {
        let config = agent_config(
            node_id,
            self.dir.join(format!("{node_id}-data")),
            &self.control_addr,
            &format!("http://127.0.0.1:{port}"),
            60_000,
        );
        let agent = NodeAgent::new(config, Vec::new());
        crate::common::fixed_disk(&agent);
        agent
    }

    /// The copy that the plane plans for B.
    pub async fn planned_copy(&self) -> PlacementAction {
        let plan = reconcile(&self.control_addr).await;
        let copy = action_of(&plan, PlacementActionKind::CopyReplica, "b").expect("copy planned");
        assert_eq!(
            (copy.shard_id.as_str(), copy.source_node_id.as_str()),
            ("s0", "a")
        );
        assert_eq!(copy.reason, "replication deficit");
        assert_eq!(
            plan.topology.len(),
            1,
            "the plan carries the published routes"
        );
        copy
    }

    /// A gets more rows while B copies it, and moves on right before B completes.
    pub async fn ingest_during_the_copy(&self, agent_b: &NodeAgent) {
        // A keeps ingesting while B bootstraps: through the export below and
        // B's install of the image. The writer stops once B has installed,
        // so the catch-up that follows works a finite backlog and converges
        // on any machine; a writer that ran on would set the replica's lag
        // by the machine's speed alone (a catch-up round costs a log read,
        // an apply, and a health probe, and on the CI container that was
        // more than eight rows of a 15 ms writer, so the bounded loop gave
        // the tick back with the replica 14 clocks behind). The step that
        // makes A move on after B's install is the before_complete hook.
        let stop = Arc::new(AtomicBool::new(false));
        let ingested = Arc::new(AtomicU64::new(DOCS as u64));
        let ingest_loop = {
            let (stop, ingested, addr, agent_b) = (
                Arc::clone(&stop),
                Arc::clone(&ingested),
                self.addr_a.clone(),
                agent_b.clone(),
            );
            tokio::spawn(async move {
                while !stop.load(Ordering::Relaxed)
                    && agent_b.stats().installs.load(Ordering::Relaxed) == 0
                {
                    let i = ingested.load(Ordering::Relaxed) as usize;
                    ingest_documents(&addr, i, i + 1).await;
                    ingested.store(i as u64 + 1, Ordering::Relaxed);
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
        };
        // Cost gate: the copy under A's read lock, with ingest running, is
        // bounded, and ingest goes on after it.
        let export = export_snapshot(&self.addr_a, &self.dir.join("export"))
            .await
            .unwrap();
        assert!(
            export.copy_millis < 2_000,
            "copy held the read lock for {} ms",
            export.copy_millis
        );
        let before = ingested.load(Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            ingested.load(Ordering::Relaxed) > before,
            "ingest resumed after the export"
        );
        eprintln!(
            "export under the read lock: {} ms for {} bytes",
            export.copy_millis, export.bytes
        );

        // Right before B completes, A moves on (more rows, flushed) without
        // reporting: B's completion cannot match the plane's record of A.
        {
            let (stop, ingested, addr, ingest_loop) = (
                Arc::clone(&stop),
                Arc::clone(&ingested),
                self.addr_a.clone(),
                Arc::new(tokio::sync::Mutex::new(Some(ingest_loop))),
            );
            agent_b.set_before_complete(Some(Arc::new(move || {
                let (stop, ingested, addr, ingest_loop) = (
                    Arc::clone(&stop),
                    Arc::clone(&ingested),
                    addr.clone(),
                    Arc::clone(&ingest_loop),
                );
                Box::pin(async move {
                    stop.store(true, Ordering::Relaxed);
                    if let Some(handle) = ingest_loop.lock().await.take() {
                        let _ = handle.await;
                    }
                    let i = ingested.load(Ordering::Relaxed) as usize;
                    ingest_documents(&addr, i, i + 3).await;
                    ingested.store(i as u64 + 3, Ordering::Relaxed);
                    flush(&addr).await;
                })
            })));
        }
    }

    /// B is refused once, completes when A has reported, and is A's replica on
    /// the routes. Answers its address.
    pub async fn bootstrap(
        &self,
        agent_a: &NodeAgent,
        agent_b: &NodeAgent,
        copy: &PlacementAction,
    ) -> String {
        let started = std::time::Instant::now();
        let error = agent_b.run_once().await.unwrap_err();
        assert!(
            error.contains("refused") && error.contains("differs from its source"),
            "{error}"
        );
        let stats = agent_b.stats();
        assert_eq!(stats.installs.load(Ordering::Relaxed), 1);
        assert_eq!(stats.completion_refusals.load(Ordering::Relaxed), 1);
        assert_eq!(stats.copies_completed.load(Ordering::Relaxed), 0);
        let plan = reconcile(&self.control_addr).await;
        assert!(
            action_of(&plan, PlacementActionKind::CopyReplica, "b").is_some(),
            "still pending"
        );
        // The copy is caught up to the live source already.
        let addr_b = agent_b.shard_addr("s0").expect("placed");
        assert_eq!(
            counts(&health(&addr_b).await),
            counts(&health(&self.addr_a).await)
        );
        // Once A reports, the retry completes with matching counts.
        agent_b.set_before_complete(None);
        assert_eq!(agent_a.report_all().await.unwrap(), 1);
        agent_b.run_once().await.unwrap();
        eprintln!("bootstrap of s0 on b: {} ms", started.elapsed().as_millis());
        assert_eq!(stats.copies_completed.load(Ordering::Relaxed), 1);
        assert_eq!(
            stats.installs.load(Ordering::Relaxed),
            1,
            "no second install"
        );
        let plan = reconcile(&self.control_addr).await;
        assert!(action_of(&plan, PlacementActionKind::CopyReplica, "b").is_none());
        let b_record = record(&plan, "b").expect("b's replica record");
        assert!(b_record.ready);
        assert_eq!(b_record.role, ShardReplicaRole::Replica as i32);
        assert_eq!(b_record.addr, addr_b);
        assert_eq!(b_record.rows, record(&plan, "a").unwrap().rows);
        assert_eq!(b_record.generation, record(&plan, "a").unwrap().generation);
        assert_eq!(
            b_record.analysis_fingerprint,
            record(&plan, "a").unwrap().analysis_fingerprint
        );
        let routes = self.coordinator.current_topology_routes();
        assert_eq!(routes.len(), 1);
        assert_eq!(routes[0].addr, self.addr_a);
        assert_eq!(routes[0].replica.as_deref(), Some(addr_b.as_str()));
        assert!(self.coordinator.current_topology_generation() > 1);
        let placed = agent_b.placed("s0").unwrap();
        assert!(placed.installed && placed.ready && placed.completed_action == copy.action_id);
        assert_eq!(placed.slot_offset, 0);
        assert_eq!((placed.hash_lo, placed.hash_hi), (0, u64::MAX));
        addr_b
    }

    /// The lease of A ends, so the plane promotes B, and the query is `want`
    /// still.
    pub async fn promote_b(&self, addr_b: &str, want: &[String]) -> ClusterPlan {
        // A's lease expires: the plane promotes B and the query still answers.
        tokio::time::sleep(Duration::from_millis(4_300)).await;
        let plan = reconcile(&self.control_addr).await;
        assert_eq!(
            plan.nodes.iter().find(|n| n.node_id == "a").unwrap().state,
            ClusterNodeState::Expired as i32
        );
        assert_eq!(
            record(&plan, "b").unwrap().role,
            ShardReplicaRole::Primary as i32
        );
        let routes = self.coordinator.current_topology_routes();
        assert_eq!(
            (routes[0].addr.as_str(), routes[0].replica.as_deref()),
            (addr_b, None)
        );
        assert_eq!(
            signature(&self.coordinator).await,
            want,
            "served by the promoted replica"
        );
        plan
    }

    /// B's worker refuses to drop the copy it now serves as primary, and A
    /// refuses to drop a configured shard.
    pub async fn refuse_to_drop(
        &self,
        agent_a: &NodeAgent,
        agent_b: &NodeAgent,
        plan: &ClusterPlan,
    ) {
        let fake = PlacementAction {
            action_id: 999,
            kind: PlacementActionKind::DropReplica as i32,
            shard_id: "s0".into(),
            source_node_id: "b".into(),
            target_node_id: "b".into(),
            ..Default::default()
        };
        let error = agent_b.execute_drop(&fake, plan).await.unwrap_err();
        assert!(error.contains("serving primary"), "{error}");
        let error = agent_a
            .execute_drop(
                &PlacementAction {
                    target_node_id: "a".into(),
                    source_node_id: "a".into(),
                    ..fake.clone()
                },
                plan,
            )
            .await
            .unwrap_err();
        assert!(error.contains("configured statically"), "{error}");
        assert_eq!(agent_b.shard_ids(), vec!["s0".to_string()]);
    }

    /// A third node C joins; draining B moves s0 to C, and B's worker removes
    /// its copy then.
    pub async fn move_to_c(&self, agent_b: &NodeAgent, addr_b: &str, want: &[String]) {
        // A third node C joins; draining B copies s0 to C, promotes C, and
        // plans the drop of B's copy, which B's worker then removes.
        let agent_c = self.agent("c", 2);
        agent_c.register().await.unwrap();
        let lease_b = agent_b.lease().unwrap();
        let plan = control_client(&self.control_addr)
            .await
            .drain_node(DrainNodeRequest {
                node_id: "b".into(),
                lease_token: lease_b.lease_token,
                collection: String::new(),
            })
            .await
            .unwrap()
            .into_inner();
        let copy =
            action_of(&plan, PlacementActionKind::CopyReplica, "c").expect("copy to c planned");
        assert_eq!(
            (copy.source_node_id.as_str(), copy.reason.as_str()),
            ("b", "graceful drain")
        );
        // C has its copy, B stops taking writes, and C takes over with the last ones.
        agent_c.run_once().await.unwrap();
        assert_eq!(agent_c.stats().copies_completed.load(Ordering::Relaxed), 0);
        agent_b.run_once().await.unwrap();
        let plan = reconcile(&self.control_addr).await;
        assert_eq!(record(&plan, "b").unwrap().closed_for, copy.action_id);
        agent_c.run_once().await.unwrap();
        assert_eq!(agent_c.stats().copies_completed.load(Ordering::Relaxed), 1);
        let addr_c = agent_c.shard_addr("s0").unwrap();
        assert_eq!(
            counts(&health(&addr_c).await),
            counts(&health(addr_b).await)
        );
        let plan = reconcile(&self.control_addr).await;
        assert_eq!(
            record(&plan, "c").unwrap().role,
            ShardReplicaRole::Primary as i32
        );
        let drop =
            action_of(&plan, PlacementActionKind::DropReplica, "b").expect("drop of b planned");
        assert_eq!(drop.shard_id, "s0");
        agent_b.run_once().await.unwrap();
        assert_eq!(agent_b.stats().drops_completed.load(Ordering::Relaxed), 1);
        assert!(agent_b.shard_ids().is_empty());
        assert!(
            !self.dir.join("b-data/s0").exists(),
            "the dropped copy's files are gone"
        );
        assert!(NodeServiceClient::connect(addr_b.to_string())
            .await
            .is_err());
        let plan = reconcile(&self.control_addr).await;
        assert!(record(&plan, "b").is_none());
        assert!(action_of(&plan, PlacementActionKind::DropReplica, "b").is_none());
        let routes = self.coordinator.current_topology_routes();
        assert_eq!(
            (routes[0].addr.as_str(), routes[0].replica.as_deref()),
            (addr_c.as_str(), None)
        );
        assert_eq!(signature(&self.coordinator).await, want, "served by c");
        agent_c.stop();
    }
}
