//! A split that stops after it placed a child and before its record says
//! the children are placed.

use std::path::{Path, PathBuf};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio_stream::Iter;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;
use tonic::{Request, Status};

use crate::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use crate::harness::{
    embedded_backend_request, fit_calibration, serve_node, test_embedding, unit_vectors,
};
use crate::node::{NodeConfig, NodeServiceImpl};
use crate::pb::install_snapshot_from_request::Source;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{
    AddDocumentsRequest, AddVectorsRequest, ClusterPlan, FlushRequest, HealthRequest,
    InstallSnapshotFromRequest, NodeLease, PlacementAction, ShardReplicaRole, ShardReplicaState,
    SlotRange, WriteGrant,
};
use crate::replication::{encode_stable_keys, STABLE_KEYS_METADATA};

use super::super::host::node_health;
use super::super::leaving::Goes;
use super::super::ports::listener_port;
use super::super::{NodeAgent, NodeAgentConfig, PlacedShard, ServedShard, SplitState};
use super::Split;
use crate::slot_range::rows_of;

#[path = "calls_tests.rs"]
mod calls;
#[path = "fence_tests.rs"]
mod fence;
#[path = "mapped_stream_tests.rs"]
mod mapped_stream;
#[path = "older_streams_tests.rs"]
mod older_streams;
#[path = "open_row_tests.rs"]
mod open_row;
#[path = "place_tests.rs"]
mod place;
#[path = "reopened_tests.rs"]
mod reopened;
#[path = "restart_tests.rs"]
mod restart;
#[path = "sent_again_tests.rs"]
mod sent_again;
#[path = "settle_tests.rs"]
mod settle;

pub(in crate::node_agent) const DIM: usize = 8;
pub(super) const MEBI: u64 = 1 << 20;
pub(in crate::node_agent) const ROWS: u64 = 8;
pub(super) const CHILDREN: [&str; 2] = ["s0-0", "s0-1"];
/// The preface of an HTTP/2 client and its empty SETTINGS frame.
const HTTP2_CLIENT_START: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0";
/// Far above the time a closed connection takes to end.
const HANG: std::time::Duration = std::time::Duration::from_secs(20);

pub(in crate::node_agent) type Server = JoinHandle<Result<(), tonic::transport::Error>>;

pub(in crate::node_agent) fn shard_config(index_path: Option<PathBuf>) -> NodeConfig {
    NodeConfig {
        index_path,
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        wal: true,
        slot_limit: Some(MEBI),
        vector_embedding: test_embedding(DIM),
        ..Default::default()
    }
}

/// `messages` as an append stream, one row each, under the rows' `keys`.
pub(in crate::node_agent) fn keyed<T>(
    messages: Vec<T>,
    keys: &[Vec<u8>],
) -> Request<Iter<std::vec::IntoIter<T>>> {
    let mut request = Request::new(tokio_stream::iter(messages));
    let keys = MetadataValue::from_bytes(&encode_stable_keys(keys).unwrap());
    request
        .metadata_mut()
        .insert_bin(STABLE_KEYS_METADATA, keys);
    request
}

/// The logged primary `s0` with its keyed rows, all on disk.
pub(super) async fn source(dir: &Path) -> ServedShard {
    let (node, addr, _server) = filled(dir.join("source")).await;
    ServedShard::configured("s0", node, addr, Some((0, u64::MAX)))
}

/// A served shard over `index` with the rows of `s0`, its address, and its
/// server.
pub(in crate::node_agent) async fn filled(index: PathBuf) -> (NodeServiceImpl, String, Server) {
    let node = NodeServiceImpl::open(shard_config(Some(index)), None).unwrap();
    let (addr, server) = serve_node(node.clone()).await;
    fill(&addr).await;
    (node, addr, server)
}

/// A served shard with the vector backend of `s0` and no rows.
pub(in crate::node_agent) async fn empty(index: PathBuf) -> (NodeServiceImpl, String, Server) {
    let node = NodeServiceImpl::open(shard_config(Some(index)), None).unwrap();
    let (addr, server) = serve_node(node.clone()).await;
    configure(&addr).await.unwrap();
    (node, addr, server)
}

/// Set the vector backend of `s0` on the shard at `addr`.
pub(in crate::node_agent) async fn configure(addr: &str) -> Result<(), Status> {
    let mut client = client_of(addr).await?;
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(64, DIM, 7));
    let backend = embedded_backend_request(DIM, 4, &shift, &scale);
    client.configure_vector_backend(backend).await?;
    Ok(())
}

/// A served shard over `index` with the image of the one at `from`: the same shard on
/// another node.
pub(in crate::node_agent) async fn copied(
    index: PathBuf,
    from: &str,
) -> (NodeServiceImpl, String, Server) {
    let node = NodeServiceImpl::open(shard_config(Some(index)), None).unwrap();
    let (addr, server) = serve_node(node.clone()).await;
    install_from(&addr, from).await;
    (node, addr, server)
}

/// Give the shard at `addr` the image of the one at `from`, as an operator does.
pub(in crate::node_agent) async fn install_from(addr: &str, from: &str) {
    try_to_install(addr, from).await.unwrap();
}

pub(in crate::node_agent) async fn try_to_install(addr: &str, from: &str) -> Result<(), Status> {
    let request = InstallSnapshotFromRequest {
        source: Some(Source::PeerAddr(from.to_string())),
        ..Default::default()
    };
    let mut client = client_of(addr).await?;
    client.install_snapshot_from(request).await?;
    Ok(())
}

/// Give the shard at `addr` the rows of `s0`, all on disk.
pub(in crate::node_agent) async fn fill(addr: &str) {
    // The number comes first, or every key hashes into the same child.
    let keys = (0..ROWS).map(|i| format!("{i} of the cases"));
    load(addr, &keys.collect::<Vec<_>>()).await.unwrap();
}

/// What a client does with a new shard: it sets the vector backend, writes a
/// row for each of `keys` and has them flushed.
pub(in crate::node_agent) async fn load(addr: &str, keys: &[String]) -> Result<(), Status> {
    configure(addr).await?;
    let mut client = client_of(addr).await?;
    add_rows(addr, keys).await?;
    client.flush(FlushRequest {}).await?;
    Ok(())
}

/// Write a row for each of `keys` to the shard at `addr`: the documents, then
/// the vectors.
pub(in crate::node_agent) async fn add_rows(addr: &str, keys: &[String]) -> Result<(), Status> {
    add_documents_of(addr, keys).await?;
    add_vectors_of(addr, keys).await
}

async fn client_of(addr: &str) -> Result<NodeServiceClient<Channel>, Status> {
    let client = NodeServiceClient::connect(addr.to_string()).await;
    client.map_err(|error| Status::unavailable(error.to_string()))
}

fn bytes_of(keys: &[String]) -> Vec<Vec<u8>> {
    keys.iter().map(|key| key.clone().into_bytes()).collect()
}

pub(in crate::node_agent) async fn add_documents_of(
    addr: &str,
    keys: &[String],
) -> Result<(), Status> {
    let mut client = client_of(addr).await?;
    // All that waits is of this one writer. Whether a shard may be gone is the caller's say.
    let health = client.health(HealthRequest {}).await?.into_inner();
    let mut own = health.waits_for_vector;
    let documents = keys.iter().map(|key| AddDocumentsRequest {
        text: format!("document {key}"),
        analysis: Some(body_spec()),
        open_from: own.take(),
        ..Default::default()
    });
    let request = keyed(documents.collect(), &bytes_of(keys));
    client.add_documents(request).await?;
    Ok(())
}

pub(in crate::node_agent) async fn add_vectors_of(
    addr: &str,
    keys: &[String],
) -> Result<(), Status> {
    let vectors = (0..keys.len() as u64).map(|i| AddVectorsRequest {
        vectors: unit_vectors(1, DIM, i),
        dim: DIM as u32,
        embedding_model: crate::harness::TEST_MODEL.into(),
        ..Default::default()
    });
    let request = keyed(vectors.collect(), &bytes_of(keys));
    let mut client = client_of(addr).await?;
    let request = crate::harness::beside(&client, request).await;
    client.add_vectors(request).await?;
    Ok(())
}

impl NodeAgent {
    /// As if a plane had named the node for these shards, for longer than any test
    /// takes. The next lease replaces that.
    pub(in crate::node_agent) fn takes_writes_for(&self, shard_ids: &[&str]) {
        let grants = shard_ids.iter().map(|shard_id| WriteGrant {
            shard_id: shard_id.to_string(),
            outlasts_lease: false,
        });
        let lease = NodeLease {
            write_grants: grants.collect(),
            lease_ms: 3_600_000,
            ..Default::default()
        };
        let grants = &self.inner.grants;
        grants.go_by(&lease, grants.now());
    }
}

fn agent_over(dir: &Path, source: ServedShard) -> NodeAgent {
    agent_under(dir, "a", "http://127.0.0.1:1", source)
}

/// The agent of node `node_id` under the control plane at `control_addr`.
pub(super) fn agent_under(
    dir: &Path,
    node_id: &str,
    control_addr: &str,
    source: ServedShard,
) -> NodeAgent {
    agent_with(dir, node_id, control_addr, vec![source])
}

/// Such an agent over the shards of its configuration.
pub(in crate::node_agent) fn agent_with(
    dir: &Path,
    node_id: &str,
    control_addr: &str,
    configured: Vec<ServedShard>,
) -> NodeAgent {
    let agent = NodeAgent::new(agent_config(dir, node_id, control_addr), configured);
    agent.inner.grants.stand_still();
    agent.takes_writes_for(&["s0"]);
    agent
}

/// The configuration of such an agent.
pub(in crate::node_agent) fn agent_config(
    dir: &Path,
    node_id: &str,
    control_addr: &str,
) -> NodeAgentConfig {
    NodeAgentConfig {
        node_id: node_id.to_string(),
        control_addr: control_addr.to_string(),
        collection: String::new(),
        failure_domain: "rack-a".to_string(),
        data_dir: dir.join("data"),
        node_addr: format!("http://{node_id}.invalid:1"),
        advertise_host: "127.0.0.1".to_string(),
        replica_listen: crate::harness::replica_listen(),
        lease_ms: 60_000,
        report_ms: 10_000,
        reconcile_ms: 10_000,
        lag_bound: 0,
        scan_parallel: 1,
        template: shard_config(None),
        phrase_index: None,
        tls: None,
        keepalive: Default::default(),
        max_message_bytes: crate::MAX_MESSAGE_BYTES,
    }
}

/// The split of `s0` on `node_id` as the plane plans it, with the children
/// on the ids from `first` mebi on: the action and the plan.
pub(super) fn planned(node_id: &str, first: u64) -> (PlacementAction, ClusterPlan) {
    let range = |part: u64| SlotRange {
        slot_offset: part * MEBI,
        slot_limit: (part + 1) * MEBI,
    };
    let action = PlacementAction {
        action_id: 1,
        shard_id: "s0".to_string(),
        target_generation: 1,
        hash_lo: 0,
        hash_hi: u64::MAX,
        child_slot_ranges: vec![range(first), range(first + 1)],
        ..Default::default()
    };
    let source = ShardReplicaState {
        shard_id: "s0".to_string(),
        node_id: node_id.to_string(),
        role: ShardReplicaRole::Primary as i32,
        rows: ROWS,
        ..Default::default()
    };
    let plan = ClusterPlan {
        replicas: vec![source],
        control_history: crate::node_agent::TEST_STATE.into(),
        ..Default::default()
    };
    (action, plan)
}

/// The split of `s0` from its record on disk or from a new one.
async fn opened<'a>(
    agent: &NodeAgent,
    (action, plan): &'a (PlacementAction, ClusterPlan),
) -> Result<Split<'a>, String> {
    let source = agent.split_source(action, plan)?;
    let dir = agent.split_dir("s0").unwrap();
    let state = agent.load_or_start_split(action, plan, &source, &dir);
    let state = state.await?;
    Ok(Split {
        action,
        plan,
        source,
        dir,
        state,
    })
}

async fn tick(agent: &NodeAgent) -> Result<(), String> {
    tick_at(agent, 1).await
}

/// One worker tick of the split up to the live tail.
pub(super) async fn tick_at(agent: &NodeAgent, first: u64) -> Result<(), String> {
    let planned = planned(agent.node_id(), first);
    let mut split = opened(agent, &planned).await?;
    assert!(!split.state.built, "this tick has the children to build");
    agent.build_split_children(&mut split).await?;
    agent.tail_children(&mut split).await
}

/// An agent that has planned the children and built nothing.
async fn agent_with_a_plan(dir: &Path) -> NodeAgent {
    let agent = agent_over(dir, source(dir).await);
    plan_the_children(&agent).await;
    agent
}

async fn plan_the_children(agent: &NodeAgent) {
    let (action, plan) = planned(agent.node_id(), 1);
    let source = agent.split_source(&action, &plan).unwrap();
    let split_dir = agent.split_dir("s0").unwrap();
    let started = agent.load_or_start_split(&action, &plan, &source, &split_dir);
    started.await.unwrap();
}

/// An agent whose first tick placed both children and could not write that
/// down.
async fn agent_with_a_lagging_record(dir: &Path) -> NodeAgent {
    let agent = agent_over(dir, source(dir).await);
    place_without_a_record(&agent).await;
    agent
}

/// Place both children of the split of `s0` and fail to write that down.
pub(super) async fn place_without_a_record(agent: &NodeAgent) {
    plan_the_children(agent).await;
    // A directory in the way of the record's next version makes that write
    // fail.
    let mut next_version = SplitState::path(&agent.split_dir("s0").unwrap()).into_os_string();
    next_version.push(".tmp");
    std::fs::create_dir(&next_version).unwrap();
    let unwritten = tick(agent).await.unwrap_err();
    assert!(unwritten.contains("split.toml.tmp"), "{unwritten}");
    assert!(CHILDREN.iter().all(|id| agent.shard_addr(id).is_some()));
    std::fs::remove_dir(&next_version).unwrap();
}

/// The agent is gone, and its listeners are closed when this returns.
async fn end(agent: NodeAgent) {
    let shards = std::mem::take(&mut *agent.shards());
    let tasks = shards
        .into_values()
        .flat_map(|shard| [shard.server, shard.signal_lane]);
    for task in tasks.flatten() {
        task.abort();
        // A signal lane that found its port taken has ended before.
        if let Err(error) = task.await {
            assert!(error.is_cancelled(), "{error}");
        }
    }
}

/// The next tick finishes the children, and they hold every row once.
async fn assert_goes_on(agent: &NodeAgent, stopped: &str) {
    let goes_on = tick(agent).await;
    assert_eq!(goes_on, Ok(()), "stopped {stopped}");
    let mut rows = 0;
    for id in CHILDREN {
        let addr = agent.shard_addr(id).expect("the child is served");
        let in_child = rows_of(&node_health(&addr, Default::default()).await.unwrap());
        assert!(in_child > 0, "{id} got none of the rows");
        rows += in_child;
    }
    assert_eq!(rows, ROWS, "stopped {stopped}");
}

pub(in crate::node_agent) fn directory(test: &str) -> PathBuf {
    let name = format!("node-agent-split-{test}-{}", std::process::id());
    let dir = std::env::temp_dir().join(name);
    std::fs::create_dir(&dir).unwrap();
    dir
}

#[tokio::test]
async fn a_split_whose_record_lags_its_placed_children_goes_on() {
    let dir = directory("lagging-record");
    let agent = agent_with_a_lagging_record(&dir).await;
    assert_goes_on(&agent, "before the record").await;
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// An earlier build did not write down which split placed a child.
#[tokio::test]
async fn a_split_replaces_the_children_that_an_earlier_build_placed() {
    let dir = directory("earlier-build");
    let agent = agent_with_a_lagging_record(&dir).await;
    for id in CHILDREN {
        let path = PlacedShard::path(&agent.shard_dir(id).unwrap());
        let record = std::fs::read_to_string(&path).unwrap();
        let (earlier, split) = record.split_once("split_action = ").unwrap();
        assert_eq!(split, "1\n", "the last field of the record");
        std::fs::write(&path, earlier).unwrap();
    }
    assert_goes_on(&agent, "before the update").await;
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A client that reached a child before the split replaced it must not
/// keep the child that is gone: its connection ends. The server's first
/// bytes say that it has accepted the connection.
#[tokio::test]
async fn a_replaced_child_closes_the_connections_it_accepted() {
    let dir = directory("replaced-connection");
    let agent = agent_with_a_lagging_record(&dir).await;
    let port = listener_port(&agent.shard_addr(CHILDREN[0]).unwrap()).unwrap();
    let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    client.write_all(HTTP2_CLIENT_START).await.unwrap();
    client.read_u8().await.unwrap();
    assert_goes_on(&agent, "before the record").await;
    let rest = tokio::time::timeout(HANG, client.read_to_end(&mut Vec::new())).await;
    assert!(rest.is_ok(), "the replaced child still holds its client");
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Something still works on a child of an earlier attempt. The next child gets the place
/// after that has ended, or both would write there.
#[tokio::test]
async fn a_replaced_child_has_ended_its_work_before_the_new_one_takes_its_place() {
    let dir = directory("replaced-work");
    let agent = agent_with_a_lagging_record(&dir).await;
    let held = agent.served(CHILDREN[0]).unwrap().node;
    let place = agent.shard_dir(CHILDREN[0]).unwrap();
    for _ in 0..2 {
        let waits = tick(&agent).await.unwrap_err();
        assert!(waits.contains("the split goes on after it"), "{waits}");
        assert!(agent.is_leaving(CHILDREN[0]) && place.exists());
    }
    drop(held);
    agent.end_leaving().unwrap();
    assert_goes_on(&agent, "before the record").await;
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The agent stops for good at each point and another one takes over.
#[tokio::test]
async fn a_split_goes_on_after_a_restart_between_its_steps() {
    for (stopped, placed) in [("after the first child", 1), ("after the second child", 2)] {
        let dir = directory(&format!("restart-{placed}"));
        let agent = agent_with_a_lagging_record(&dir).await;
        for id in &CHILDREN[placed..] {
            let child = agent.shards().remove(*id).unwrap();
            assert!(agent.let_go(child, Goes::Dropped).await.unwrap());
        }
        let source = agent.served("s0").unwrap();
        end(agent).await;

        let agent = agent_over(&dir, source);
        assert_eq!(agent.open_placed().await.unwrap(), CHILDREN[..placed]);
        assert_goes_on(&agent, stopped).await;
        agent.stop();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// The split built the child itself, so it need not open to be replaced.
#[tokio::test]
async fn a_split_replaces_a_child_of_its_own_that_did_not_open() {
    let dir = directory("closed-child");
    let agent = agent_with_a_lagging_record(&dir).await;
    let source = agent.served("s0").unwrap();
    let segments = agent.shard_dir(CHILDREN[0]).unwrap().join("shard.segments");
    end(agent).await;
    std::fs::write(segments.join("segments.json"), "garbage").unwrap();

    let agent = agent_over(&dir, source);
    assert_eq!(agent.open_placed().await.unwrap(), CHILDREN[1..]);
    assert!(agent.closed_shards().contains_key(CHILDREN[0]));
    assert_goes_on(&agent, "with a child closed").await;
    assert!(agent.closed_shards().is_empty());
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Somebody can have put a shard of another collection there, and a directory
/// without a record is not known at all. A split takes neither.
#[tokio::test]
async fn a_directory_that_is_not_of_this_split_is_left_alone() {
    let other_shard = PlacedShard {
        shard_id: CHILDREN[1].to_string(),
        collection: "another".to_string(),
        ..Default::default()
    };
    for (test, record) in [("foreign", Some(other_shard)), ("unknown", None)] {
        let dir = directory(test);
        let agent = agent_over(&dir, source(&dir).await);
        let taken = agent.shard_dir(CHILDREN[1]).unwrap();
        std::fs::create_dir_all(&taken).unwrap();
        std::fs::write(taken.join("shard"), "their image").unwrap();
        if let Some(record) = &record {
            record.write(&taken).unwrap();
        }
        for attempt in ["first", "second"] {
            let refused = tick(&agent).await.expect_err(attempt);
            assert!(refused.contains("not of this split"), "{refused}");
            assert!(refused.contains(CHILDREN[1]), "{refused}");
            assert!(agent.shard_addr(CHILDREN[0]).is_none(), "{attempt}");
        }
        let kept = std::fs::read_to_string(taken.join("shard")).unwrap();
        assert_eq!(kept, "their image");
        assert_eq!(PlacedShard::load(&taken).unwrap(), record);
        agent.stop();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// The node got a shard of that name in its configuration after the split
/// had planned its children.
#[tokio::test]
async fn a_configured_shard_with_the_name_of_a_child_is_left_alone() {
    let dir = directory("configured");
    let agent = agent_with_a_plan(&dir).await;
    let config = NodeConfig {
        slot_offset: 3 * MEBI,
        slot_limit: Some(4 * MEBI),
        ..shard_config(Some(dir.join("configured")))
    };
    let node = NodeServiceImpl::open(config, None).unwrap();
    let (addr, _server) = serve_node(node.clone()).await;
    let configured = ServedShard::configured(CHILDREN[1], node, addr.clone(), None);
    agent.shards().insert(CHILDREN[1].to_string(), configured);
    let refused = tick(&agent).await.unwrap_err();
    let named = "the configured shard of that name";
    assert!(refused.contains(named), "{refused}");
    assert_eq!(agent.shard_addr(CHILDREN[1]), Some(addr));
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A stop inside a build leaves half an image, and a directory can stand
/// empty at a child's place. Neither holds a row of anyone.
#[tokio::test]
async fn a_split_builds_over_half_an_image_and_an_empty_place() {
    let dir = directory("half-an-image");
    let agent = agent_over(&dir, source(&dir).await);
    let placing = agent.split_dir("s0").unwrap().join("build").join("placing");
    let half = crate::node::segments_root(&placing.join(CHILDREN[0]).join("shard"));
    std::fs::create_dir_all(&half).unwrap();
    std::fs::write(half.join("segments.json"), "half a manifest").unwrap();
    std::fs::create_dir_all(agent.shard_dir(CHILDREN[1]).unwrap()).unwrap();
    assert_goes_on(&agent, "inside a build").await;
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}
