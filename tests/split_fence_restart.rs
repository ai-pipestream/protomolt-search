//! A configured shard that a split took out of service stays fenced
//! after the process restarts: the serving binary reads the split's
//! marker when it opens the shard and refuses every ingest stream into
//! it, before its listener accepts. Before, the fence lived only in the
//! split's memory, so after a restart a client still writing to the old
//! address got `OK` for rows that no route or report named, and search
//! never found them.
#![cfg(unix)]

#[path = "common/dir.rs"]
mod dir;
#[path = "common/held_port.rs"]
mod held_port;
#[path = "common/write_calls.rs"]
mod write_calls;

use std::path::Path;
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};

use pipestream_search::analyzer::body_spec;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, DeleteDocumentsRequest, ExportSnapshotRequest,
    FlushRequest, HealthRequest,
};
use pipestream_search::test_support::{without_core_files, ForkGuarded as _};
use tonic::transport::Channel;

const BIN: &str = env!("CARGO_BIN_EXE_pipestream-search");
/// The embedding model of the shard.
const MODEL: &str = "split-fence-unit-vectors";
const LISTENING: &str = "NodeService listening on";
const LIMIT: Duration = Duration::from_secs(30);

/// A node process, killed when it is dropped.
struct Node(Child);

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The serving binary with configured shard s0 on `port`, a member of a
/// control plane at `control` (nothing listens there; the agent retries
/// registration), its data directory `data_dir`.
fn spawn(scratch: &Path, data_dir: &Path, port: u16, control: u16) -> Node {
    let process = without_core_files(BIN)
        .arg("--role=node")
        .arg(format!("--node-listen=127.0.0.1:{port}"))
        .arg(format!("--index={}", scratch.join("s0.tv").display()))
        .arg("--shard-id=s0")
        .arg("--node-id=a")
        .arg(format!("--control-addr=http://127.0.0.1:{control}"))
        .arg(format!("--data-dir={}", data_dir.display()))
        .arg(format!("--advertise-addr=127.0.0.1:{port}"))
        .arg("--vector-field=vector")
        .arg("--analysis-addr=native")
        .arg(format!("--vector-embedding-model={MODEL}"))
        .args([
            "--vector-embedding-dims=8",
            "--vector-embedding-similarity=dot_product",
            "--vector-embedding-normalize=false",
        ])
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(scratch.join("node.log")).unwrap())
        .spawn_guarded()
        .expect("spawn pipestream-search");
    Node(process)
}

/// Wait for the node's listener, failing on an exit or after `LIMIT`.
fn wait_listening(node: &mut Node, log: &Path) -> String {
    let deadline = Instant::now() + LIMIT;
    loop {
        let said = std::fs::read_to_string(log).unwrap_or_default();
        if said.contains(LISTENING) {
            return said;
        }
        if let Some(status) = node.0.try_wait().unwrap() {
            panic!("the node exited ({status}): {said}");
        }
        assert!(Instant::now() < deadline, "the node never listened: {said}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_split_source_refuses_writes_after_a_restart() {
    let scratch = dir::tempdir("split-fence-restart");
    let data_dir = scratch.join("data");
    // What a split of s0 leaves on the node (the unnamed collection's root).
    let retired = data_dir.join("unnamed").join("retired");
    std::fs::create_dir_all(&retired).unwrap();
    std::fs::write(retired.join("s0"), "split by action 7 into s0-0 and s0-1\n").unwrap();
    let (listen, control) = (held_port::hold(), held_port::hold());
    let port = listen.addr.port();
    let mut node = spawn(&scratch, &data_dir, port, control.addr.port());
    let said = wait_listening(&mut node, &scratch.join("node.log"));
    assert!(said.contains("shard \"s0\": ingest refused"), "{said}");

    let mut client = NodeServiceClient::connect(format!("http://127.0.0.1:{port}"))
        .await
        .unwrap();
    let write = client
        .add_vectors(tokio_stream::iter([AddVectorsRequest::vectors_only(
            vec![0.5; 8],
            8,
            MODEL,
        )]))
        .await
        .expect_err("a write into the split-out source is refused");
    assert_eq!(write.code(), tonic::Code::FailedPrecondition, "{write:?}");
    for named in ["ingest is fenced", "split by action 7 into s0-0 and s0-1"] {
        assert!(
            write.message().contains(named),
            "{named:?} in {}",
            write.message()
        );
    }
    // Queries keep answering.
    let health = client.health(HealthRequest {}).await.unwrap().into_inner();
    assert_eq!(health.num_vectors, 0, "{health:?}");
    drop(node);
    let _ = std::fs::remove_dir_all(&scratch);
}

/// Without a marker the same start accepts the write: the fence is the
/// marker's, not the configuration's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_with_no_split_marker_is_not_fenced() {
    let scratch = dir::tempdir("split-fence-none");
    let data_dir = scratch.join("data");
    let (listen, control) = (held_port::hold(), held_port::hold());
    let port = listen.addr.port();
    let mut node = spawn(&scratch, &data_dir, port, control.addr.port());
    let said = wait_listening(&mut node, &scratch.join("node.log"));
    assert!(!said.contains("ingest refused"), "{said}");
    let mut client = NodeServiceClient::connect(format!("http://127.0.0.1:{port}"))
        .await
        .unwrap();
    let write = client
        .add_vectors(tokio_stream::iter([AddVectorsRequest::vectors_only(
            vec![0.5; 8],
            8,
            MODEL,
        )]))
        .await;
    let added = write.expect("the write is taken").into_inner().added;
    assert_eq!(added, 1);
    drop(node);
    let _ = std::fs::remove_dir_all(&scratch);
}

/// Every write into the split-out source is refused after a restart, not
/// only an ingest stream: a delete or a replacement it took would leave
/// the document in search from a child, and a binding or a snapshot
/// install would change a shard no route names. The rows on disk stay as
/// they were.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_write_into_a_split_source_is_refused_after_a_restart() {
    let scratch = dir::tempdir("split-fence-writes");
    let data_dir = scratch.join("data");
    let log = scratch.join("node.log");
    let (listen, control) = (held_port::hold(), held_port::hold());
    let port = listen.addr.port();
    let mut node = spawn(&scratch, &data_dir, port, control.addr.port());
    wait_listening(&mut node, &log);
    let mut client = connect(port).await;
    loaded_with_one_delete(&mut client, &scratch.join("image")).await;
    drop(node);
    let retired = data_dir.join("unnamed").join("retired");
    std::fs::create_dir_all(&retired).unwrap();
    std::fs::write(retired.join("s0"), "split by action 7 into s0-0 and s0-1\n").unwrap();
    let mut node = spawn(&scratch, &data_dir, port, control.addr.port());
    wait_listening(&mut node, &log);
    let mut client = connect(port).await;
    let results = write_calls::send_every_write(&mut client, &scratch.join("image"), 8).await;
    write_calls::assert_all_fenced(results, "split by action 7 into s0-0 and s0-1");
    let health = client.health(HealthRequest {}).await.unwrap().into_inner();
    assert_eq!(
        (health.live_docs, health.deleted_docs),
        (3, 1),
        "{health:?}"
    );
    drop(node);
    let _ = std::fs::remove_dir_all(&scratch);
}

async fn connect(port: u16) -> NodeServiceClient<Channel> {
    NodeServiceClient::connect(format!("http://127.0.0.1:{port}"))
        .await
        .unwrap()
}

/// Four documents, a snapshot of them exported to `image` (which an
/// install would bring back), then the last one deleted (so the delete
/// call works on this shard when it is not fenced), flushed.
async fn loaded_with_one_delete(client: &mut NodeServiceClient<Channel>, image: &Path) {
    let documents = (0..4).map(|i| AddDocumentsRequest {
        text: format!("court opinion number {i}"),
        analysis: Some(body_spec()),
        ..Default::default()
    });
    let added = client
        .add_documents(tokio_stream::iter(documents.collect::<Vec<_>>()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(added.added, 4);
    client.flush(FlushRequest {}).await.unwrap();
    client
        .export_snapshot(ExportSnapshotRequest {
            directory: image.display().to_string(),
        })
        .await
        .unwrap();
    let deleted = client
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![added.first_id + 3],
            expected_wal_generation: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(deleted.deleted, 1);
    client.flush(FlushRequest {}).await.unwrap();
}

/// The node service calls that change nothing: reads, searches, health,
/// exports and the log feed.
const READS: [&str; 32] = [
    "AggregateShard",
    "Bm25PhraseQuery",
    "Bm25Query",
    "Bm25QueryStream",
    "Bm25Rescore",
    "BrowseShard",
    "CheckBackendRows",
    "EvaluateBoolean",
    "ExactVectorRescore",
    "ExpandParents",
    "ExpandTermPrefix",
    "ExportSnapshot",
    "FetchValues",
    "GetDocuments",
    "GetVectorBackend",
    "Health",
    "HybridShard",
    "QuantileCounts",
    "ReadWal",
    "RescoreMatryoshka",
    "ResolveFilterBitmap",
    "ResolveLexicalBitmap",
    "ResolveParents",
    "ResolveVectorBitmap",
    "ScoreSplade",
    "SearchShard",
    "ShardLegs",
    "StreamSearch",
    "StreamSnapshot",
    "SuggestTerms",
    "TermStats",
    "VectorRescore",
];

/// Calls that write but need no fence check: `Flush` persists rows the
/// shard already took and adds none; `InstallSnapshot` is always refused
/// as unimplemented.
const NO_FENCE: [&str; 2] = ["Flush", "InstallSnapshot"];

/// Every call of the node service is listed as a write (fenced, and sent
/// by `every_write_into_a_split_source_is_refused_after_a_restart`), a
/// call that needs no fence, or a read. A call added to the service
/// without a place here fails.
#[test]
fn every_node_service_call_is_listed_against_the_fence() {
    let set = include_bytes!(concat!(env!("OUT_DIR"), "/search_descriptor.bin"));
    let pool = prost_reflect::DescriptorPool::decode(&set[..]).unwrap();
    let service = pool
        .get_service_by_name("ai.protomolt.search.v1.NodeService")
        .expect("the node service");
    let mut calls: Vec<String> = service.methods().map(|m| m.name().to_string()).collect();
    calls.sort();
    let mut listed: Vec<String> = write_calls::WRITES
        .iter()
        .chain(&NO_FENCE)
        .chain(&READS)
        .map(|name| name.to_string())
        .collect();
    listed.sort();
    assert_eq!(calls, listed);
}
