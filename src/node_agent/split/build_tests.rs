//! The slot ranges a split gives its children, and the slot limits that
//! keep every shard inside its own range.

use crate::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use crate::harness::serve_node;
use crate::harness::TEST_MODEL;
use crate::node::{NodeConfig, NodeServiceImpl};
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::node_service_server::NodeService;
use crate::pb::{
    AddDocumentsRequest, AddVectorsRequest, ClusterPlan, HealthRequest, PlacementAction,
    ShardReplicaState, SlotRange,
};

use tonic::Request;

use super::super::{NodeAgent, NodeAgentConfig, ServedShard, SplitChild};

const MEBI: u64 = 1 << 20;
const DIM: usize = 8;

type Client = NodeServiceClient<tonic::transport::Channel>;

/// A served, empty in-memory shard at `slot_offset` with the given slot
/// limit, and a client to it.
async fn empty_shard(
    shard_id: &str,
    slot_offset: u64,
    slot_limit: Option<u64>,
) -> (ServedShard, Client) {
    let config = NodeConfig {
        vector_embedding: crate::harness::test_embedding(DIM),
        slot_offset,
        slot_limit,
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        ..Default::default()
    };
    let node = NodeServiceImpl::new(None, config);
    let (addr, _server) = serve_node(node.clone()).await;
    let client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    (ServedShard::configured(shard_id, node, addr, None), client)
}

async fn add_documents(client: &mut Client, rows: usize) -> Result<(), tonic::Status> {
    let documents: Vec<_> = (0..rows)
        .map(|row| AddDocumentsRequest {
            text: format!("document {row}"),
            analysis: Some(body_spec()),
            ..Default::default()
        })
        .collect();
    client
        .add_documents(tokio_stream::iter(documents))
        .await
        .map(|_| ())
}

async fn add_vectors(client: &mut Client, rows: usize) -> Result<(), tonic::Status> {
    let vectors = AddVectorsRequest::vectors_only(
        (0..rows * DIM).map(|i| (i % 7) as f32 + 1.0).collect(),
        DIM as u32,
        TEST_MODEL,
    );
    client
        .add_vectors(tokio_stream::iter([vectors]))
        .await
        .map(|_| ())
}

/// A served in-memory shard at `slot_offset` holding `rows` documents.
async fn shard(
    shard_id: &str,
    slot_offset: u64,
    slot_limit: Option<u64>,
    rows: usize,
) -> ServedShard {
    let (shard, mut client) = empty_shard(shard_id, slot_offset, slot_limit).await;
    add_documents(&mut client, rows).await.unwrap();
    shard
}

/// `(vectors, document slots)` as the shard reports them.
async fn counts(shard: &ServedShard) -> (u64, u64) {
    let health = NodeService::health(&shard.node, Request::new(HealthRequest {}))
        .await
        .unwrap()
        .into_inner();
    (health.num_vectors, health.document_slots)
}

fn agent(shards: Vec<ServedShard>) -> NodeAgent {
    let config = NodeAgentConfig {
        node_id: "a".to_string(),
        control_addr: "http://127.0.0.1:1".to_string(),
        collection: String::new(),
        failure_domain: "rack-a".to_string(),
        data_dir: std::env::temp_dir().join("node-agent-split-slots-unused"),
        node_addr: "http://127.0.0.1:1".to_string(),
        advertise_host: "127.0.0.1".to_string(),
        replica_listen: "127.0.0.1:0".parse().unwrap(),
        lease_ms: 60_000,
        report_ms: 10_000,
        reconcile_ms: 10_000,
        lag_bound: 0,
        scan_parallel: 1,
        template: NodeConfig::default(),
        phrase_index: None,
        tls: None,
        max_message_bytes: crate::MAX_MESSAGE_BYTES,
        keepalive: Default::default(),
    };
    let agent = NodeAgent::new(config, shards);
    agent.inner.grants.stand_still();
    agent
}

/// The plane's record of a shard on this node, as of its last report.
fn record(
    shard_id: &str,
    slot_offset: u64,
    slot_limit: Option<u64>,
    rows: u64,
) -> ShardReplicaState {
    ShardReplicaState {
        shard_id: shard_id.to_string(),
        node_id: "a".to_string(),
        slot_offset,
        slot_limit,
        rows,
        ..Default::default()
    }
}

/// A split of `s0` (2 rows) whose action reserves `ranges`.
async fn plan_split(
    agent: &NodeAgent,
    plan: &ClusterPlan,
    ranges: &[(u64, u64)],
) -> Result<Vec<SplitChild>, String> {
    let action = PlacementAction {
        shard_id: "s0".to_string(),
        hash_lo: 0,
        hash_hi: u64::MAX,
        child_slot_ranges: ranges
            .iter()
            .map(|&(slot_offset, slot_limit)| SlotRange {
                slot_offset,
                slot_limit,
            })
            .collect(),
        ..Default::default()
    };
    agent.plan_split_children(&action, plan, 2).await
}

fn only_s0() -> ClusterPlan {
    ClusterPlan {
        replicas: vec![record("s0", 0, Some(MEBI), 2)],
        ..Default::default()
    }
}

const RESERVED: [(u64, u64); 2] = [(MEBI, 2 * MEBI), (2 * MEBI, 3 * MEBI)];

/// The children take the ranges the control plane reserved, in order,
/// and split the hash range at its midpoint.
#[tokio::test]
async fn children_take_the_ranges_the_plane_reserved() {
    let agent = agent(vec![shard("s0", 0, Some(MEBI), 2).await]);
    let children = plan_split(&agent, &only_s0(), &RESERVED).await.unwrap();
    let ranges: Vec<(u64, u64)> = children
        .iter()
        .map(|child| (child.slot_offset, child.slot_limit))
        .collect();
    assert_eq!(ranges, RESERVED);
    assert_eq!(children[0].hash_hi + 1, children[1].hash_lo);
}

/// The node refuses a split, by name, when the action reserves no ranges
/// or the wrong number, when a range is smaller than the source, when a
/// shard served here states no limit, or when a range overlaps a shard
/// served here.
#[tokio::test]
async fn a_split_the_node_cannot_place_safely_is_refused() {
    let agent_one = agent(vec![shard("s0", 0, Some(MEBI), 2).await]);
    for (ranges, expected) in [
        (&[][..], "the action reserves 0 child id range(s), not two"),
        (
            &RESERVED[..1],
            "the action reserves 1 child id range(s), not two",
        ),
        (
            &[(MEBI, MEBI + 1), (MEBI + 1, MEBI + 3)][..],
            "the reserved range 1048576..1048577 holds fewer ids than the source's 2 rows",
        ),
        (
            &[(MEBI / 2, MEBI / 2 + 4), (MEBI / 2 + 4, MEBI / 2 + 8)][..],
            "split child \"s0-0\" starts at id 524288, inside the range 0..1048576 of shard \"s0\"",
        ),
    ] {
        let err = plan_split(&agent_one, &only_s0(), ranges)
            .await
            .unwrap_err();
        assert!(err.contains(expected), "{err}");
    }
    let unlimited = agent(vec![
        shard("s0", 0, Some(MEBI), 2).await,
        shard("s1", 4 * MEBI, None, 2).await,
    ]);
    let err = plan_split(&unlimited, &only_s0(), &RESERVED)
        .await
        .unwrap_err();
    assert!(err.contains("shard \"s1\" states no slot limit"), "{err}");
}

/// The overlap case: a neighbour just below a split's first id keeps
/// taking writes after the split is planned. Its limit stops it on the
/// id before the children's range. (The vector leg's check is
/// `a_vector_batch_crossing_the_limit_fails_as_a_unit`.)
#[tokio::test]
async fn a_neighbour_cannot_grow_into_a_split_s_children() {
    let (neighbour, mut client) = empty_shard("s1", MEBI - 3, Some(MEBI)).await;
    add_documents(&mut client, 3).await.unwrap();
    let status = add_documents(&mut client, 1).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status:?}");
    let expected = format!("appending 1 id(s) from {MEBI} would reach its slot limit {MEBI}");
    assert!(status.message().contains(&expected), "{status:?}");
    assert_eq!(
        counts(&neighbour).await,
        (0, 3),
        "the failed append left no row"
    );
}

/// A vector batch that would cross the limit fails as a unit: no row of
/// it is stored.
#[tokio::test]
async fn a_vector_batch_crossing_the_limit_fails_as_a_unit() {
    let (shard, mut client) = empty_shard("s1", 100, Some(104)).await;
    add_vectors(&mut client, 3).await.unwrap();
    let status = add_vectors(&mut client, 2).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status:?}");
    let expected = "appending 2 id(s) from 103 would reach its slot limit 104";
    assert!(status.message().contains(expected), "{status:?}");
    add_vectors(&mut client, 1).await.unwrap();
    assert_eq!(counts(&shard).await, (4, 0));
}

/// Opening a stored shard fails a limit at or below its offset, or one
/// below the ids it already holds, and opens with a limit that fits.
#[tokio::test]
async fn opening_a_shard_fails_a_limit_that_cannot_hold_it() {
    let dir = std::env::temp_dir().join(format!("split-slot-open-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let config = |slot_limit: Option<u64>| NodeConfig {
        index_path: Some(dir.join("shard.tv")),
        slot_offset: 100,
        slot_limit,
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        ..Default::default()
    };
    {
        let node = NodeServiceImpl::open(config(None), None).unwrap();
        let (addr, server) = serve_node(node.clone()).await;
        let mut client = NodeServiceClient::connect(addr).await.unwrap();
        add_documents(&mut client, 5).await.unwrap();
        node.flush_index().unwrap();
        server.abort();
    }
    let open = |limit: u64| NodeServiceImpl::open(config(Some(limit)), None).map(|_| ());
    let err = open(100).unwrap_err();
    assert!(
        err.contains("slot limit 100 is not above its slot offset 100"),
        "{err}"
    );
    let err = open(104).unwrap_err();
    assert!(
        err.contains("it holds ids 100..105, past its slot limit 104"),
        "{err}"
    );
    open(105).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A node that restarts mid-split resumes from its split record and keeps
/// the ranges it started with, whatever ranges it is handed again.
#[tokio::test]
async fn a_restart_mid_split_keeps_the_reserved_ranges() {
    let dir = std::env::temp_dir().join(format!("split-slot-resume-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let served = shard("s0", 0, Some(MEBI), 2).await;
    let source = super::SplitSource {
        node: served.node.clone(),
        addr: served.addr.clone(),
        index: dir.join("unused.tv"),
    };
    let action = |ranges: &[(u64, u64)]| PlacementAction {
        action_id: 7,
        shard_id: "s0".to_string(),
        hash_lo: 0,
        hash_hi: u64::MAX,
        child_slot_ranges: ranges
            .iter()
            .map(|&(slot_offset, slot_limit)| SlotRange {
                slot_offset,
                slot_limit,
            })
            .collect(),
        ..Default::default()
    };
    let ranges = |state: &super::super::SplitState| -> Vec<(u64, u64)> {
        state
            .children
            .iter()
            .map(|child| (child.slot_offset, child.slot_limit))
            .collect()
    };
    let first = agent(vec![served.snapshot()])
        .load_or_start_split(&action(&RESERVED), &only_s0(), &source, &dir)
        .await
        .unwrap();
    assert_eq!(ranges(&first), RESERVED);

    let other = [(5 * MEBI, 6 * MEBI), (6 * MEBI, 7 * MEBI)];
    let resumed = agent(vec![served])
        .load_or_start_split(&action(&other), &only_s0(), &source, &dir)
        .await
        .unwrap();
    assert_eq!(ranges(&resumed), RESERVED);
    std::fs::remove_dir_all(&dir).unwrap();
}
