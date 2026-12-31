//! The live tail of a reshard holds each child's acknowledgment of the
//! source's binding to the logged record before its clock moves.

use super::*;

use pb::node_service_client::NodeServiceClient;
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::replication::{catch_up_children_once, LiveChild, LiveReshardState};

const MID: u64 = u64::MAX / 2;

type ServerTask = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

fn child(addr: &str, hash_lo: u64, hash_hi: u64) -> LiveChild {
    LiveChild {
        addr: addr.to_string(),
        replica: None,
        hash_lo,
        hash_hi,
        slot_offset: 0,
        base_vectors: 0,
        base_document_slots: 0,
        applied_vectors: 0,
        applied_documents: 0,
    }
}

/// The binding the shard at `path` published to its segment catalog.
fn catalog_binding(path: &std::path::Path) -> Option<StoredBinding> {
    pipestream_search::segments::OpenedSegmentSet::open(pipestream_search::node::segments_root(
        path,
    ))
    .ok()
    .and_then(|set| set.binding().cloned())
}

/// A source bound to [`binding`] and flushed, holding no rows: its
/// address, its WAL generation, and its server.
async fn bound_source(config: NodeConfig) -> (String, (u64, String), ServerTask) {
    let (address, server) = common::start_empty_node(config).await;
    let mut source = NodeServiceClient::connect(address.clone()).await.unwrap();
    let binding = binding();
    let request = pb::ApplyWalBindingRequest {
        plan_fingerprint: binding.plan_fingerprint,
        body_path: binding.body_path,
        vector_binding: binding.vector_binding,
        index_contract: binding.index_contract,
        ..Default::default()
    };
    source.apply_wal_binding(request).await.unwrap();
    source.flush(pb::FlushRequest {}).await.unwrap();
    let health = source.health(pb::HealthRequest {}).await.unwrap();
    let health = health.into_inner();
    (address, (health.wal_generation, health.wal_log_id), server)
}

/// An empty directory of the test's own under the target's temporary one.
fn fresh_root(name: &str) -> std::path::PathBuf {
    let root = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

#[tokio::test]
async fn the_live_tail_stops_at_a_child_that_does_not_acknowledge_the_binding() {
    let root = fresh_root("index_contract_live_tail");
    let config = |name: &str| NodeConfig {
        vector_field: "semantic".into(),
        index_path: Some(root.join(format!("{name}.tv"))),
        wal: true,
        analysis_addr: Some(pipestream_search::analyzer::NATIVE_ANALYSIS_BACKEND.into()),
        integer_fields: vec!["id".into()],
        ..Default::default()
    };
    let (source, (generation, log_id), source_server) = bound_source(config("source")).await;

    // The first child accepts the binding and leaves the index contract
    // out of its reply; the tail stops there, before the second.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let old = format!("http://{}", listener.local_addr().unwrap());
    let omit_policy = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let old_server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(OldBindingReply {
                node: NodeServiceImpl::new(None, config("old")),
                omit_policy: omit_policy.clone(),
            })
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let (late, late_server) = common::start_empty_node(config("late")).await;
    let state = LiveReshardState {
        source,
        source_hash_lo: 0,
        source_hash_hi: u64::MAX,
        source_slot_offset: None,
        source_wal_generation: generation,
        source_clock: 0,
        source_log_id: log_id,
        old_topology_generation: 1,
        new_topology_generation: 2,
        children: vec![child(&old, 0, MID), child(&late, MID + 1, u64::MAX)],
    };
    let error = catch_up_children_once(&state)
        .await
        .expect_err("a child that did not store the binding cannot advance the tail");
    assert_eq!(
        error,
        format!(
            "the live child {old} did not acknowledge the explicit index contract; upgrade the \
             receiver"
        )
    );
    // What each child took is what its own flush publishes: the first
    // holds the binding it accepted, the second was never sent one.
    let paths = ["old", "late"].map(|name| config(name).index_path.unwrap());
    for child in [&old, &late] {
        let mut client = NodeServiceClient::connect(child.clone()).await.unwrap();
        client.flush(pb::FlushRequest {}).await.unwrap();
    }
    assert_eq!(
        paths.each_ref().map(|path| catalog_binding(path)),
        [Some(binding()), None]
    );

    // The retry starts from the clock the failed tail left alone: the
    // first child is bound already and says so, the second binds now.
    omit_policy.store(false, std::sync::atomic::Ordering::SeqCst);
    let tailed = catch_up_children_once(&state).await.unwrap();
    assert!(tailed.source_clock > state.source_clock);
    assert_eq!(tailed.children, state.children, "the source holds no rows");
    let bound = Some(binding());
    assert_eq!(
        paths.each_ref().map(|path| catalog_binding(path)),
        [bound.clone(), bound]
    );
    assert_eq!(catch_up_children_once(&tailed).await.unwrap(), tailed);
    for server in [source_server, late_server, old_server] {
        server.abort();
        let _ = server.await;
    }
    std::fs::remove_dir_all(root).unwrap();
}
