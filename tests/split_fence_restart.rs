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

use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};

use pipestream_search::analyzer::body_spec;
use pipestream_search::pb::install_snapshot_from_request::Source;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, ApplyWalBindingRequest, CommitReplacementsRequest,
    DeleteDocumentsRequest, ExportSnapshotRequest, FlushRequest, HealthRequest,
    InstallSnapshotFromRequest, Replacement,
};
use pipestream_search::test_support::{without_core_files, ForkGuarded as _};
use tonic::transport::Channel;

const BIN: &str = env!("CARGO_BIN_EXE_pipestream-search");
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

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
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
        .args([
            "--vector-embedding-model=split-fence-unit-vectors",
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
    let port = free_port();
    let mut node = spawn(&scratch, &data_dir, port, free_port());
    let said = wait_listening(&mut node, &scratch.join("node.log"));
    assert!(said.contains("shard \"s0\": ingest refused"), "{said}");

    let mut client = NodeServiceClient::connect(format!("http://127.0.0.1:{port}"))
        .await
        .unwrap();
    let write = client
        .add_vectors(tokio_stream::iter([AddVectorsRequest::vectors_only(
            vec![0.5; 8],
            8,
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
    let port = free_port();
    let mut node = spawn(&scratch, &data_dir, port, free_port());
    let said = wait_listening(&mut node, &scratch.join("node.log"));
    assert!(!said.contains("ingest refused"), "{said}");
    let mut client = NodeServiceClient::connect(format!("http://127.0.0.1:{port}"))
        .await
        .unwrap();
    let write = client
        .add_vectors(tokio_stream::iter([AddVectorsRequest::vectors_only(
            vec![0.5; 8],
            8,
        )]))
        .await;
    assert_eq!(
        write.map(|r| r.into_inner().added).ok(),
        Some(1),
        "the write is taken"
    );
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
    let port = free_port();
    let mut node = spawn(&scratch, &data_dir, port, free_port());
    wait_listening(&mut node, &log);
    let mut client = connect(port).await;
    loaded_with_one_delete(&mut client, &scratch.join("image")).await;
    drop(node);
    let retired = data_dir.join("unnamed").join("retired");
    std::fs::create_dir_all(&retired).unwrap();
    std::fs::write(retired.join("s0"), "split by action 7 into s0-0 and s0-1\n").unwrap();
    let mut node = spawn(&scratch, &data_dir, port, free_port());
    wait_listening(&mut node, &log);
    let mut client = connect(port).await;
    for (call, refused) in writes(&mut client, &scratch).await {
        let error = refused.expect_err(call);
        assert_eq!(
            error.code(),
            tonic::Code::FailedPrecondition,
            "{call}: {error:?}"
        );
        assert!(
            error.message().contains("ingest is fenced"),
            "{call}: {error:?}"
        );
        assert!(
            error.message().contains("split by action 7"),
            "{call}: {error:?}"
        );
    }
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

type Refusal = Result<(), tonic::Status>;

/// Each write call with a request it would act on, and its result.
async fn writes(
    client: &mut NodeServiceClient<Channel>,
    scratch: &Path,
) -> Vec<(&'static str, Refusal)> {
    let delete = client
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![0],
            expected_wal_generation: None,
        })
        .await;
    let replace = client
        .commit_replacements(CommitReplacementsRequest {
            replacements: vec![Replacement {
                old_doc_id: 1,
                new_doc_id: 2,
            }],
            expected_wal_generation: None,
        })
        .await;
    let bind = client
        .apply_wal_binding(ApplyWalBindingRequest {
            plan_fingerprint: "plan".into(),
            body_path: "body".into(),
            ..Default::default()
        })
        .await;
    let install = client
        .install_snapshot_from(InstallSnapshotFromRequest {
            source: Some(Source::Directory(
                scratch.join("image").display().to_string(),
            )),
            ..Default::default()
        })
        .await;
    vec![
        ("DeleteDocuments", delete.map(drop)),
        ("CommitReplacements", replace.map(drop)),
        ("ApplyWalBinding", bind.map(drop)),
        ("InstallSnapshotFrom", install.map(drop)),
    ]
}
