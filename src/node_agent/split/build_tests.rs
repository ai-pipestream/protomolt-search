//! The slot ranges a split gives its children, and the slot limits that
//! keep every shard inside its own range.

use crate::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use crate::harness::serve_node;
use crate::node::{NodeConfig, NodeServiceImpl};
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::node_service_server::NodeService;
use crate::pb::{
    AddDocumentsRequest, AddVectorsRequest, ClusterPlan, HealthRequest, PlacementAction,
    ShardReplicaState,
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
    };
    NodeAgent::new(config, shards)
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

/// The children planning gives a split of `s0` (2 rows).
async fn plan_split(agent: &NodeAgent, plan: &ClusterPlan) -> Result<Vec<SplitChild>, String> {
    let action = PlacementAction {
        shard_id: "s0".to_string(),
        hash_lo: 0,
        hash_hi: u64::MAX,
        ..Default::default()
    };
    agent.plan_split_children(&action, plan, 2).await
}

/// `(slot_offset, slot_limit)` of each planned child.
async fn child_ranges(agent: &NodeAgent, plan: &ClusterPlan) -> Vec<(u64, u64)> {
    let children = plan_split(agent, plan).await.unwrap();
    children
        .iter()
        .map(|child| (child.slot_offset, child.slot_limit))
        .collect()
}

#[tokio::test]
async fn children_start_above_every_known_limit_and_end_where_the_next_begins() {
    // The sibling holds five ids and may grow to 3 MEBI. The plan last
    // heard of it under a lower limit, or not at all.
    let agent = agent(vec![
        shard("s0", 0, Some(MEBI), 2).await,
        shard("s1", MEBI, Some(3 * MEBI), 5).await,
    ]);
    for sibling in [Some(record("s1", MEBI, Some(2 * MEBI), 1)), None] {
        let plan = ClusterPlan {
            replicas: std::iter::once(record("s0", 0, Some(MEBI), 2))
                .chain(sibling)
                .collect(),
            ..Default::default()
        };
        assert_eq!(
            child_ranges(&agent, &plan).await,
            [(3 * MEBI, 4 * MEBI), (4 * MEBI, 5 * MEBI)]
        );
    }
}

#[tokio::test]
async fn children_of_the_only_shard_start_on_the_next_span() {
    let agent = agent(vec![shard("s0", 0, Some(MEBI), 2).await]);
    let plan = ClusterPlan {
        replicas: vec![record("s0", 0, Some(MEBI), 2)],
        ..Default::default()
    };
    assert_eq!(
        child_ranges(&agent, &plan).await,
        [(MEBI, 2 * MEBI), (2 * MEBI, 3 * MEBI)]
    );
}

/// A shard with no limit could grow into any range planned above it, so
/// planning fails and names it, whether it is served here or known only
/// to the plan.
#[tokio::test]
async fn a_split_fails_while_a_known_shard_states_no_limit() {
    let served = agent(vec![
        shard("s0", 0, Some(MEBI), 2).await,
        shard("s1", MEBI, None, 2).await,
    ]);
    let plan = ClusterPlan {
        replicas: vec![record("s0", 0, Some(MEBI), 2)],
        ..Default::default()
    };
    let err = plan_split(&served, &plan).await.unwrap_err();
    assert!(err.contains("shard \"s1\" states no slot limit"), "{err}");

    let remote = agent(vec![shard("s0", 0, Some(MEBI), 2).await]);
    let plan = ClusterPlan {
        replicas: vec![record("s0", 0, Some(MEBI), 2), record("s2", MEBI, None, 9)],
        ..Default::default()
    };
    let err = plan_split(&remote, &plan).await.unwrap_err();
    assert!(err.contains("shard \"s2\" states no slot limit"), "{err}");
}

/// The overlap case: a sibling just below the children's first
/// id keeps taking writes after the split is planned. Its limit stops it
/// on the id before the children's range. (The vector leg's check is
/// `a_vector_batch_crossing_the_limit_fails_as_a_unit`.)
#[tokio::test]
async fn a_sibling_cannot_grow_into_the_planned_children() {
    let agent = agent(vec![shard("s0", 0, Some(MEBI - 3), 2).await]);
    let (sibling, mut client) = empty_shard("s1", MEBI - 3, Some(MEBI)).await;
    add_documents(&mut client, 2).await.unwrap();
    let plan = ClusterPlan {
        replicas: vec![
            record("s0", 0, Some(MEBI - 3), 2),
            record("s1", MEBI - 3, Some(MEBI), 2),
        ],
        ..Default::default()
    };
    let children = child_ranges(&agent, &plan).await;
    assert_eq!(
        children[0].0, MEBI,
        "the children start at the sibling's limit"
    );

    add_documents(&mut client, 1).await.unwrap();
    let status = add_documents(&mut client, 1).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status:?}");
    let expected = format!("appending 1 id(s) from {MEBI} would reach its slot limit {MEBI}");
    assert!(status.message().contains(&expected), "{status:?}");
    assert_eq!(
        counts(&sibling).await,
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

/// Startup fails a limit at or below the offset, or one below the ids the
/// shard already holds.
#[tokio::test]
async fn a_limit_that_cannot_hold_the_shard_fails_at_startup() {
    let (shard, mut client) = empty_shard("s1", 100, None).await;
    add_documents(&mut client, 5).await.unwrap();
    let with_limit = |limit: u64| {
        let mut node = shard.node.clone();
        node.config.slot_limit = Some(limit);
        node.check_slot_limit()
    };
    let err = with_limit(100).unwrap_err();
    assert!(
        err.contains("slot limit 100 is not above its slot offset 100"),
        "{err}"
    );
    let err = with_limit(104).unwrap_err();
    assert!(
        err.contains("it holds ids 100..105, past its slot limit 104"),
        "{err}"
    );
    assert!(with_limit(105).is_ok());
}
