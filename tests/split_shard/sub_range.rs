//! `SPLIT_SHARD` of one shard of a two-shard collection: the source
//! covers a part of the hash space, and its sibling is left as it was.

use super::*;

use pipestream_search::coordinator::stable_routing_hash;
use pipestream_search::pb::ShardReplicaState;

const S1_SLOT_OFFSET: u64 = 1 << 20;

pub(super) fn key_hash(i: usize) -> u64 {
    stable_routing_hash(format!("case-{i}").as_bytes())
}

/// The two shards' ranges. The keys hash into two tight clusters; the
/// second shard's range starts between them and is centred on the upper
/// cluster's median, so that shard alone passes the split threshold and
/// both of its halves hold rows.
fn ranges() -> [(u64, u64); 2] {
    let mut hashes: Vec<u64> = (0..DOCS + 5).map(key_hash).collect();
    hashes.sort_unstable();
    let upper = &hashes[hashes.len() / 4..];
    let median = upper[upper.len() / 2];
    let s0_top = median
        .checked_sub(u64::MAX - median)
        .expect("the upper key cluster's median lies in the upper half of the hash space");
    assert!(hashes[0] < s0_top && s0_top < upper[0]);
    [(0, s0_top), (s0_top + 1, u64::MAX)]
}

/// The configured shard document `i` routes to.
fn shard_of(i: usize) -> usize {
    usize::from(key_hash(i) > ranges()[0].1)
}

/// Configured shards on one node, the coordinator over them, the plane,
/// and the node's agent.
pub(super) struct Fleet {
    nodes: Vec<NodeServiceImpl>,
    pub(super) addrs: Vec<String>,
    pub(super) coordinator: CoordinatorServiceImpl,
    pub(super) control_addr: String,
    pub(super) agent: NodeAgent,
}

pub(super) async fn open_shard(index_path: PathBuf, slot_offset: u64) -> (NodeServiceImpl, String) {
    let node = NodeServiceImpl::open(
        NodeConfig {
            slot_offset,
            slot_limit: Some(slot_offset + S1_SLOT_OFFSET),
            ..shard_config(index_path)
        },
        None,
    )
    .unwrap();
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
    (node, addr)
}

/// The fleet with documents `0..DOCS` flushed on the shards their keys
/// route to. The plane splits a primary above `split_rows` rows.
async fn two_shard_fleet(dir: &std::path::Path, split_rows: u64) -> Fleet {
    let shards = vec![
        open_shard(dir.join("a/s0/shard"), 0).await,
        open_shard(dir.join("a/s1/shard"), S1_SLOT_OFFSET).await,
    ];
    for i in 0..DOCS {
        ingest_keyed(&shards[shard_of(i)].1, i).await.unwrap();
    }
    for (_, addr) in &shards {
        client(addr).await.flush(FlushRequest {}).await.unwrap();
    }
    fleet_of(dir, shards, &ranges(), split_rows).await
}

/// The fleet of `shards`, named `s0`, `s1` and so on, with their `ranges`.
pub(super) async fn fleet_of(
    dir: &std::path::Path,
    shards: Vec<(NodeServiceImpl, String)>,
    ranges: &[(u64, u64)],
    split_rows: u64,
) -> Fleet {
    let policy = ControlPolicy {
        lease_ms: 60_000,
        replication_factor: 1,
        split_rows,
        merge_rows: 0,
        compact_segments: u32::MAX,
        compact_tombstone_ppm: 1_000_000,
        history_limit: 8,
    };
    fleet_under(dir, shards, ranges, policy).await
}

pub(super) async fn fleet_under(
    dir: &std::path::Path,
    shards: Vec<(NodeServiceImpl, String)>,
    ranges: &[(u64, u64)],
    policy: ControlPolicy,
) -> Fleet {
    let (nodes, addrs): (Vec<_>, Vec<_>) = shards.into_iter().unzip();
    let coordinator = CoordinatorServiceImpl::new(addrs.clone())
        .with_bm25(
            Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            Default::default(),
        )
        .with_topology_generation(1)
        .with_hot_topology(ranges.iter().copied().map(Some).collect())
        .unwrap();
    let plane = DurableControlPlane::open(dir.join("control.json"), policy).unwrap();
    plane
        .bootstrap_topology(1, &coordinator.current_topology_routes())
        .unwrap();
    let control_addr =
        serve_control(ClusterControlService::new(plane).with_coordinator(coordinator.clone()))
            .await;
    let served = nodes
        .iter()
        .zip(&addrs)
        .zip(ranges)
        .enumerate()
        .map(|(i, ((node, addr), range))| {
            let id = format!("s{i}");
            ServedShard::configured(&id, node.clone(), addr.clone(), Some(*range))
        })
        .collect();
    let agent = NodeAgent::new(agent_config(dir, &control_addr, &addrs[0]), served);
    crate::common::fixed_disk(&agent);
    Fleet {
        nodes,
        addrs,
        coordinator,
        control_addr,
        agent,
    }
}

pub(super) fn primaries(plan: &ClusterPlan, prefix: &str) -> Vec<ShardReplicaState> {
    let mut found: Vec<_> = plan
        .replicas
        .iter()
        .filter(|r| r.shard_id.starts_with(prefix))
        .cloned()
        .collect();
    found.sort_by_key(|r| r.hash_lo);
    assert!(found
        .iter()
        .all(|r| r.role == ShardReplicaRole::Primary as i32 && r.ready));
    found
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_shard_of_two_splits_into_children_that_tile_its_own_range() {
    let dir = tempdir("split-sub-range");
    let rows: Vec<u64> = (0..2)
        .map(|shard| (0..DOCS + 5).filter(|i| shard_of(*i) == shard).count() as u64)
        .collect();
    // Only the larger shard is over the threshold, and its halves are not.
    let split_rows = 25;
    assert!(rows[0] <= split_rows && rows[1] - 5 > split_rows && rows[1] / 2 < split_rows - 5);
    let ranges = ranges();
    let fleet = two_shard_fleet(&dir, split_rows).await;
    fleet.agent.register().await.unwrap();
    assert_eq!(fleet.agent.report_all().await.unwrap(), 2);
    let plan = reconcile(&fleet.control_addr).await;
    let splits: Vec<_> = plan
        .actions
        .iter()
        .filter(|a| a.kind == PlacementActionKind::SplitShard as i32)
        .collect();
    assert_eq!(splits.len(), 1, "only the over-full shard splits");
    assert_eq!(splits[0].shard_id, "s1");
    assert_eq!((splits[0].hash_lo, splits[0].hash_hi), ranges[1]);

    // Rows after the baseline's flush reach the children through the tail.
    for i in DOCS..DOCS + 5 {
        ingest_keyed(&fleet.addrs[shard_of(i)], i).await.unwrap();
    }
    let want = signature(&fleet.coordinator).await;
    fleet.agent.run_once().await.unwrap();
    let completed = &fleet.agent.stats().splits_completed;
    assert_eq!(completed.load(std::sync::atomic::Ordering::Relaxed), 1);

    let plan = reconcile(&fleet.control_addr).await;
    assert!(plan.replicas.iter().all(|r| r.shard_id != "s1"));
    let sibling = primaries(&plan, "s0");
    assert_eq!(sibling.len(), 1);
    assert_eq!((sibling[0].hash_lo, sibling[0].hash_hi), ranges[0]);
    let children = primaries(&plan, "s1-");
    assert_eq!(children.len(), 2);
    assert_eq!(children[0].hash_lo, ranges[1].0);
    assert_eq!(children[0].hash_hi + 1, children[1].hash_lo);
    assert_eq!(children[1].hash_hi, ranges[1].1);
    assert_eq!(children[0].rows + children[1].rows, rows[1]);
    assert!(children.iter().all(|r| r.rows > 0));
    assert!(children.iter().all(|r| r.slot_offset >= 2 * S1_SLOT_OFFSET));
    assert_eq!(children[0].slot_limit, Some(children[1].slot_offset));
    assert_eq!(fleet.coordinator.current_topology_routes().len(), 3);
    assert_eq!(signature(&fleet.coordinator).await, want);
    let mut served = fleet.agent.shard_ids();
    served.sort();
    assert_eq!(served, ["s0", "s1-0", "s1-1"]);

    // The sibling still takes writes; a second pass finds nothing to do.
    let late = (DOCS + 5..)
        .find(|i| shard_of(*i) == 0)
        .expect("some later key routes to the sibling");
    ingest_keyed(&fleet.addrs[0], late).await.unwrap();
    let health = NodeService::health(&fleet.nodes[0], Request::new(HealthRequest {}))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(health.bm25_docs, rows[0] + 1);
    fleet.agent.run_once().await.unwrap();
    assert_eq!(completed.load(std::sync::atomic::Ordering::Relaxed), 1);
}
