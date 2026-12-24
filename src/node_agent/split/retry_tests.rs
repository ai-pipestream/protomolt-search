//! A split that stops before its record says the children are placed.

use std::path::{Path, PathBuf};

use tonic::metadata::MetadataValue;
use tonic::Request;

use crate::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use crate::harness::{
    embedded_backend_request, fit_calibration, serve_node, test_embedding, unit_vectors,
};
use crate::node::{NodeConfig, NodeServiceImpl};
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{
    AddDocumentsRequest, ClusterPlan, FlushRequest, PlacementAction, ShardReplicaRole,
    ShardReplicaState,
};
use crate::replication::{encode_stable_keys, STABLE_KEYS_METADATA};

use super::super::{NodeAgent, NodeAgentConfig, ServedShard, SplitState};
use super::Split;

const DIM: usize = 8;

fn shard_config(index_path: Option<PathBuf>) -> NodeConfig {
    NodeConfig {
        index_path,
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        wal: true,
        vector_embedding: test_embedding(DIM),
        ..Default::default()
    }
}

/// The logged primary `s0` with four keyed documents, all on disk.
async fn source(dir: &Path) -> ServedShard {
    let config = shard_config(Some(dir.join("source")));
    let node = NodeServiceImpl::open(config, None).unwrap();
    let (addr, _server) = serve_node(node.clone()).await;
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(64, DIM, 7));
    let backend = embedded_backend_request(DIM, 4, &shift, &scale);
    client.configure_vector_backend(backend).await.unwrap();
    let keys: Vec<Vec<u8>> = (0..4).map(|i| format!("case-{i}").into_bytes()).collect();
    let documents = keys.iter().map(|key| AddDocumentsRequest {
        text: format!("document {}", String::from_utf8_lossy(key)),
        analysis: Some(body_spec()),
        ..Default::default()
    });
    let documents: Vec<_> = documents.collect();
    let mut request = Request::new(tokio_stream::iter(documents));
    let keys = MetadataValue::from_bytes(&encode_stable_keys(&keys).unwrap());
    request
        .metadata_mut()
        .insert_bin(STABLE_KEYS_METADATA, keys);
    client.add_documents(request).await.unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    ServedShard::configured("s0", node, addr, None)
}

fn agent(dir: &Path, source: ServedShard) -> NodeAgent {
    let config = NodeAgentConfig {
        node_id: "a".to_string(),
        control_addr: "http://127.0.0.1:1".to_string(),
        collection: String::new(),
        failure_domain: "rack-a".to_string(),
        data_dir: dir.join("data"),
        node_addr: "http://127.0.0.1:1".to_string(),
        advertise_host: "127.0.0.1".to_string(),
        replica_listen: "127.0.0.1:0".parse().unwrap(),
        lease_ms: 60_000,
        report_ms: 10_000,
        reconcile_ms: 10_000,
        lag_bound: 0,
        scan_parallel: 1,
        template: shard_config(None),
        phrase_index: None,
        tls: None,
        max_message_bytes: crate::MAX_MESSAGE_BYTES,
    };
    NodeAgent::new(config, vec![source])
}

/// The baseline step as one worker tick runs it: from the split's record
/// on disk, or from a new one.
async fn build_tick(
    agent: &NodeAgent,
    action: &PlacementAction,
    plan: &ClusterPlan,
) -> Result<(), String> {
    let source = agent.split_source(action, plan)?;
    let dir = agent.split_dir(&action.shard_id);
    let state = agent
        .load_or_start_split(action, plan, &source, &dir)
        .await?;
    assert!(!state.built, "this tick has the children to build");
    let mut split = Split {
        action,
        plan,
        source,
        dir,
        state,
    };
    agent.build_split_children(&mut split).await
}

/// The first tick places both children and cannot write that down. The
/// next one has the same split to go on with.
#[tokio::test]
async fn a_split_whose_record_lags_its_placed_children_goes_on() {
    let dir = std::env::temp_dir().join(format!("node-agent-split-retry-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let agent = agent(&dir, source(&dir).await);
    let action = PlacementAction {
        action_id: 1,
        shard_id: "s0".to_string(),
        target_generation: 1,
        hash_lo: 0,
        hash_hi: u64::MAX,
        ..Default::default()
    };
    let plan = ClusterPlan {
        replicas: vec![ShardReplicaState {
            shard_id: "s0".to_string(),
            node_id: "a".to_string(),
            role: ShardReplicaRole::Primary as i32,
            rows: 4,
            ..Default::default()
        }],
        ..Default::default()
    };
    // The record is first written when the split starts; a directory in
    // the way of its next version makes that write fail.
    let split_dir = agent.split_dir("s0");
    let record = agent.split_source(&action, &plan).unwrap();
    let started = agent.load_or_start_split(&action, &plan, &record, &split_dir);
    started.await.unwrap();
    let mut next_version = SplitState::path(&split_dir).into_os_string();
    next_version.push(".tmp");
    std::fs::create_dir(&next_version).unwrap();

    let unwritten = build_tick(&agent, &action, &plan).await.unwrap_err();
    assert!(unwritten.contains("split.toml.tmp"), "{unwritten}");
    assert!(agent.shard_addr("s0-0").is_some() && agent.shard_addr("s0-1").is_some());

    std::fs::remove_dir(&next_version).unwrap();
    build_tick(&agent, &action, &plan)
        .await
        .expect("the split goes on where it stopped");
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}
