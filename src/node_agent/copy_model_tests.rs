use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::harness::serve_node;
use crate::node::NodeServiceImpl;
use crate::node_agent::split::retry_tests::{
    add_rows, agent_config, configure, directory, filled, shard_config, DIM, ROWS,
};
use crate::node_agent::NodeAgent;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{
    ApplyWalBindingRequest, FlushRequest, MappedVectorBinding, PlacementAction, ShardReplicaState,
    StreamSnapshotRequest,
};

/// A node of another model than the source's vectors fetches no image, in
/// no round: its copy stays placed, empty and not ready, and over three
/// rounds fewer bytes come from the source than one image of it holds.
#[tokio::test]
async fn a_node_of_another_model_fetches_no_image() {
    let dir = directory("copy-of-another-model");
    let (_a, a_addr, _a_server) = filled(dir.join("a")).await;
    let (relay, fetched) = counting_relay(&a_addr).await;
    let mut config = agent_config(&dir, "c", "http://127.0.0.1:1");
    config.template.vector_embedding = Some(crate::harness::embedding("model-b", DIM));
    let agent = NodeAgent::new(config, Vec::new());
    agent.inner.grants.stand_still();
    let (action, source) = copy_of_s0(relay.clone());
    let plan = crate::node_agent::named_plan();
    for _ in 0..3 {
        let refused = agent.install_copy(&action, &source, &plan).await.err();
        let refused = refused.expect("a copy of another model");
        assert!(
            refused.contains(crate::harness::TEST_MODEL) && refused.contains("model-b"),
            "{refused}"
        );
        assert_eq!(agent.inner.stats.installs.load(Ordering::Relaxed), 0);
        let copy = agent.served("s0").expect("the empty copy is placed");
        let request = tonic::Request::new(crate::pb::HealthRequest {});
        let health = crate::pb::node_service_server::NodeService::health(&copy.node, request);
        assert_eq!(health.await.unwrap().into_inner().num_vectors, 0);
        assert!(agent.closed_shards().is_empty());
    }
    let rounds = fetched.load(Ordering::Relaxed);
    take_one_image(&relay).await;
    let image = fetched.load(Ordering::Relaxed) - rounds;
    assert!(
        rounds < image,
        "{rounds} bytes in three rounds; one image takes {image}"
    );
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The action that places a copy of s0 on node c, and its source at `addr`.
fn copy_of_s0(addr: String) -> (PlacementAction, ShardReplicaState) {
    let action = PlacementAction {
        shard_id: "s0".into(),
        source_node_id: "a".into(),
        target_node_id: "c".into(),
        ..Default::default()
    };
    let source = ShardReplicaState {
        shard_id: "s0".into(),
        node_id: "a".into(),
        addr,
        hash_hi: u64::MAX,
        ..Default::default()
    };
    (action, source)
}

/// A node that declares another vector field than the source's mapped
/// binding fetches no image: over three rounds, fewer bytes come from the
/// source than one image of it holds.
#[tokio::test]
async fn a_node_of_another_vector_field_fetches_no_image() {
    let dir = directory("copy-of-another-field");
    let source = NodeServiceImpl::open(shard_config(Some(dir.join("a"))), None).unwrap();
    let (a_addr, _a_server) = serve_node(source).await;
    configure(&a_addr).await.unwrap();
    let mut client = NodeServiceClient::connect(a_addr.clone()).await.unwrap();
    client
        .apply_wal_binding(binding_of("vector"))
        .await
        .unwrap();
    let keys: Vec<_> = (0..ROWS).map(|row| format!("{row} of the field")).collect();
    add_rows(&a_addr, &keys).await.unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    let (relay, fetched) = counting_relay(&a_addr).await;
    let mut config = agent_config(&dir, "c", "http://127.0.0.1:1");
    config.template.vector_field = "other".into();
    let agent = NodeAgent::new(config, Vec::new());
    agent.inner.grants.stand_still();
    let (action, source) = copy_of_s0(relay.clone());
    let plan = crate::node_agent::named_plan();
    for _ in 0..3 {
        let refused = agent.install_copy(&action, &source, &plan).await.err();
        let refused = refused.expect("a copy under another field");
        let named = "is bound to vector field \"vector\", but this node declares \"other\"";
        assert!(refused.contains(named), "{refused}");
    }
    let rounds = fetched.load(Ordering::Relaxed);
    take_one_image(&relay).await;
    let image = fetched.load(Ordering::Relaxed) - rounds;
    assert!(
        rounds < image,
        "{rounds} bytes in three rounds; one image takes {image}"
    );
    assert!(agent.closed_shards().is_empty());
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A mapped binding of `field` under the embedding the test shards state.
fn binding_of(field: &str) -> ApplyWalBindingRequest {
    let fingerprint = "a".repeat(64);
    let vector = MappedVectorBinding {
        format_version: 2,
        field: field.into(),
        source_path: "embedding".into(),
        declared_dimensions: DIM as u32,
        plan_fingerprint: fingerprint.clone(),
        embedding: crate::harness::test_embedding(DIM),
    };
    ApplyWalBindingRequest {
        plan_fingerprint: fingerprint,
        body_path: "body".into(),
        vector_binding: vector.encode_to_vec(),
        ..Default::default()
    }
}

/// Take one whole image of the shard through the relay at `relay`.
async fn take_one_image(relay: &str) {
    let mut client = NodeServiceClient::connect(relay.to_string()).await.unwrap();
    let mut chunks = client
        .stream_snapshot(StreamSnapshotRequest {})
        .await
        .unwrap()
        .into_inner();
    while chunks.message().await.unwrap().is_some() {}
}

/// An address that relays to `to`, and the count of the bytes that came
/// back from `to` through it.
async fn counting_relay(to: &str) -> (String, Arc<AtomicU64>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let to = to.trim_start_matches("http://").to_string();
    let fetched = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&fetched);
    tokio::spawn(async move {
        while let Ok((inbound, _)) = listener.accept().await {
            let Ok(outbound) = TcpStream::connect(&to).await else {
                continue;
            };
            let ((mut from_client, mut to_client), (mut from_source, mut to_source)) =
                (inbound.into_split(), outbound.into_split());
            tokio::spawn(async move { tokio::io::copy(&mut from_client, &mut to_source).await });
            let counted = Arc::clone(&counted);
            tokio::spawn(async move {
                let mut buffer = vec![0; 64 << 10];
                while let Ok(read @ 1..) = from_source.read(&mut buffer).await {
                    counted.fetch_add(read as u64, Ordering::Relaxed);
                    if to_client.write_all(&buffer[..read]).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    (addr, fetched)
}
