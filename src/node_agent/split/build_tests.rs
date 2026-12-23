//! The slot ranges a split gives its children.

use crate::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use crate::harness::serve_node;
use crate::node::{NodeConfig, NodeServiceImpl};
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::node_service_server::NodeService;
use crate::pb::{
    AddDocumentsRequest, AddVectorsRequest, ClusterPlan, DeleteDocumentsRequest, HealthRequest,
    PlacementAction, ShardReplicaState,
};

use tonic::Request;

use super::super::{NodeAgent, NodeAgentConfig, ServedShard};

const MEBI: u64 = 1 << 20;
const DIM: usize = 8;

type Client = NodeServiceClient<tonic::transport::Channel>;

/// A served, empty in-memory shard at `slot_offset`, and a client to it.
async fn empty_shard(shard_id: &str, slot_offset: u64) -> (ServedShard, Client) {
    let config = NodeConfig {
        slot_offset,
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        ..Default::default()
    };
    let node = NodeServiceImpl::new(None, config);
    let (addr, _server) = serve_node(node.clone()).await;
    let client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    (ServedShard::configured(shard_id, node, addr, None), client)
}

async fn add_documents(client: &mut Client, rows: usize) {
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
        .unwrap();
}

/// A served in-memory shard at `slot_offset` holding `rows` documents.
async fn shard(shard_id: &str, slot_offset: u64, rows: usize) -> ServedShard {
    let (shard, mut client) = empty_shard(shard_id, slot_offset).await;
    add_documents(&mut client, rows).await;
    shard
}

/// `(vectors, document slots, live documents)` as the shard reports them.
async fn counts(shard: &ServedShard) -> (u64, u64, u64) {
    let health = NodeService::health(&shard.node, Request::new(HealthRequest {}))
        .await
        .unwrap()
        .into_inner();
    (health.num_vectors, health.document_slots, health.live_docs)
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
fn record(shard_id: &str, slot_offset: u64, rows: u64) -> ShardReplicaState {
    ShardReplicaState {
        shard_id: shard_id.to_string(),
        node_id: "a".to_string(),
        slot_offset,
        rows,
        ..Default::default()
    }
}

/// The slot offsets of the children a split of `s0` (2 rows) would get.
async fn child_slot_offsets(agent: &NodeAgent, plan: &ClusterPlan) -> Vec<u64> {
    let action = PlacementAction {
        shard_id: "s0".to_string(),
        hash_lo: 0,
        hash_hi: u64::MAX,
        ..Default::default()
    };
    let children = agent.plan_split_children(&action, plan, 2).await.unwrap();
    children.iter().map(|child| child.slot_offset).collect()
}

#[tokio::test]
async fn children_start_above_a_larger_sibling_the_plan_is_behind_on() {
    // The sibling's five ids run from MEBI - 4 up to MEBI itself: the
    // children start above the last id, not on it.
    let agent = agent(vec![
        shard("s0", 0, 2).await,
        shard("s1", MEBI - 4, 5).await,
    ]);
    // The plane last heard of the sibling at one row, or not at all.
    for sibling in [Some(record("s1", MEBI - 4, 1)), None] {
        let plan = ClusterPlan {
            replicas: std::iter::once(record("s0", 0, 2)).chain(sibling).collect(),
            ..Default::default()
        };
        assert_eq!(
            child_slot_offsets(&agent, &plan).await,
            [2 * MEBI, 3 * MEBI]
        );
    }
}

#[tokio::test]
async fn children_of_the_only_shard_start_on_the_next_span() {
    let agent = agent(vec![shard("s0", 0, 2).await]);
    let plan = ClusterPlan {
        replicas: vec![record("s0", 0, 2)],
        ..Default::default()
    };
    assert_eq!(child_slot_offsets(&agent, &plan).await, [MEBI, 2 * MEBI]);
}

/// A shard's ceiling is one past the last id it has handed out: by
/// whichever of its two row counters is ahead, and with the rows it has
/// deleted.
#[tokio::test]
async fn a_siblings_ceiling_counts_its_vectors_and_its_deleted_rows() {
    let (vectors_only, mut client) = empty_shard("s1", MEBI - 4).await;
    let vectors = AddVectorsRequest {
        vectors: (0..5 * DIM).map(|i| (i % 7) as f32 + 1.0).collect(),
        dim: DIM as u32,
        ..Default::default()
    };
    client
        .add_vectors(tokio_stream::iter([vectors]))
        .await
        .unwrap();
    assert_eq!(counts(&vectors_only).await, (5, 0, 5));

    let (tombstoned, mut client) = empty_shard("s1", MEBI - 4).await;
    add_documents(&mut client, 5).await;
    let delete = DeleteDocumentsRequest {
        doc_ids: vec![MEBI - 4, MEBI - 3],
        ..Default::default()
    };
    client.delete_documents(delete).await.unwrap();
    assert_eq!(counts(&tombstoned).await, (0, 5, 3));

    // Either way the sibling's last id is MEBI.
    for sibling in [vectors_only, tombstoned] {
        let agent = agent(vec![shard("s0", 0, 2).await, sibling]);
        let plan = ClusterPlan {
            replicas: vec![record("s0", 0, 2)],
            ..Default::default()
        };
        assert_eq!(
            child_slot_offsets(&agent, &plan).await,
            [2 * MEBI, 3 * MEBI]
        );
    }
}
