//! Multi-process acceptance test (phase 3): the write path and calibration
//! distribution across real OS processes on one machine.
//!
//! Scenario: two node processes + one coordinator process (the actual
//! binary, temp dirs and ports). The test pushes the SAME seeded
//! calibration to both nodes via ConfigureVectorBackend, ingests disjoint vector
//! sets over AddVectors, and requires the coordinator's top-k to equal the
//! monolithic reference EXACTLY — losslessness for data that arrived over
//! the wire, not just prebuilt indexes. Then one node is SIGTERMed (proving
//! save-on-shutdown persistence) and restarted, and the search is
//! re-verified against the reloaded shard.
//!
//! A second scenario ends the process between the two calls of one row, its
//! document and its vector.

mod common;

use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use pipestream_search::node_agent::PlacedShard;
use pipestream_search::pb::cluster_control_client::ClusterControlClient;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_client::SearchServiceClient;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, CompactShardRequest, FlushRequest, GetDocumentsRequest,
    HealthRequest, RegisterNodeRequest, ReportShardRequest, SearchRequest, ShardReplicaRole,
    ShardReplicaState,
};
use pipestream_search::vector::VectorIndex;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use common::{held_port, monolithic_topk, unit_vectors, BIT_WIDTH, DIM};

#[path = "multiprocess/rows_coming_back.rs"]
mod rows_coming_back;
#[path = "multiprocess/split_fence.rs"]
mod split_fence;
#[path = "multiprocess/takeover.rs"]
mod takeover;
#[path = "multiprocess/unsaved_rows.rs"]
mod unsaved_rows;

const BIN: &str = env!("CARGO_BIN_EXE_pipestream-search");
const SHARD_VECTORS: usize = 3_000;

/// Kill-on-drop guard so a failed assertion never leaks server processes.
struct Proc(Child);

impl Proc {
    fn spawn(args: &[String]) -> Self {
        Self::spawn_reporting(args, Stdio::null())
    }

    fn spawn_reporting(args: &[String], stderr: impl Into<Stdio>) -> Self {
        Proc(
            Command::new(BIN)
                .args(args)
                .stdout(Stdio::null())
                .stderr(stderr)
                .spawn()
                .expect("spawn pipestream-search"),
        )
    }

    fn pid(&self) -> u32 {
        self.0.id()
    }

    /// SIGTERM, then wait for exit (save-on-shutdown must run first).
    fn terminate(self) {
        self.ended();
    }

    /// [`Self::terminate`], and how the process ended.
    fn ended(mut self) -> ExitStatus {
        let _ = Command::new("/bin/kill")
            .args(["-TERM", &self.pid().to_string()])
            .status();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match self.0.try_wait() {
                Ok(Some(status)) => return status,
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(50))
                }
                Ok(None) => panic!("process {} did not exit after SIGTERM", self.pid()),
                Err(e) => panic!("wait on {}: {e}", self.pid()),
            }
        }
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn node_args(port: u16, index: &Path, slot_offset: u64) -> Vec<String> {
    vec![
        "--role=node".into(),
        format!("--node-listen=127.0.0.1:{port}"),
        format!("--index={}", index.display()),
        format!("--slot-offset={slot_offset}"),
        "--chunk-blocks=8".into(),
        "--vector-field=vector".into(),
        "--vector-embedding-model=multiprocess-unit-vectors".into(),
        format!("--vector-embedding-dims={DIM}"),
        "--vector-embedding-similarity=dot_product".into(),
        "--vector-embedding-normalize=false".into(),
    ]
}

async fn wait_ready(addr: &str) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if NodeServiceClient::connect(format!("http://{addr}"))
            .await
            .is_ok()
        {
            return;
        }
        assert!(Instant::now() < deadline, "node at {addr} never came up");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn add_vectors(addr: &str, vectors: Vec<f32>) -> pipestream_search::pb::AddVectorsResponse {
    let client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let (tx, rx) = mpsc::channel(4);
    // Two batches, to exercise the streaming path.
    let half = vectors.len() / 2;
    tx.send(AddVectorsRequest::vectors_only(
        vectors[..half].to_vec(),
        0,
        "multiprocess-unit-vectors",
    ))
    .await
    .unwrap();
    tx.send(AddVectorsRequest::vectors_only(
        vectors[half..].to_vec(),
        0,
        "multiprocess-unit-vectors",
    ))
    .await
    .unwrap();
    drop(tx);
    pipestream_search::harness::add_vectors(&client, ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner()
}

async fn coordinator_topk(coord: &str, query: &[f32], k: u32) -> Vec<(u64, u32)> {
    let mut client = SearchServiceClient::connect(coord.to_string())
        .await
        .unwrap();
    let response = client
        .search(SearchRequest {
            field: "vector".into(),
            embedding_model: "multiprocess-unit-vectors".into(),
            request_id: String::new(),
            k,
            vector: query.to_vec(),
            collapse_parents: false,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    response
        .hits
        .iter()
        .map(|h| (h.vector_id, h.score.to_bits()))
        .collect()
}

/// Fit one calibration on `corpus` and push it to both nodes.
async fn seed_calibration(nodes: [&str; 2], corpus: &[f32]) -> (Vec<f32>, Vec<f32>) {
    let (shift, scale) = common::fit_calibration(DIM, BIT_WIDTH, &corpus[..2_000 * DIM]);
    for addr in nodes {
        let mut client = NodeServiceClient::connect(format!("http://{addr}"))
            .await
            .unwrap();
        let resp = client
            .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
                DIM, BIT_WIDTH, &shift, &scale,
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(!resp.already_configured, "first seed must lock, not no-op");
    }
    (shift, scale)
}

/// The cluster's top-k equals the monolithic reference, for several queries
/// and two k values.
async fn assert_lossless(coord: &str, monolithic: &VectorIndex, when: &str) {
    for qi in 0..3u64 {
        for k in [10u32, 100] {
            let query = unit_vectors(1, DIM, 0x9C33_1000 + qi);
            let got = coordinator_topk(coord, &query, k).await;
            let want = monolithic_topk(monolithic, &query, k as usize);
            assert_eq!(got, want, "{when}: query {qi} k={k}: cluster != monolithic");
        }
    }
}

/// The restarted node at `addr` holds its rows and its calibration.
async fn assert_restored(addr: &str, shift: &[f32], earlier_pid: u32) {
    let cal = NodeServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap()
        .get_vector_backend(pipestream_search::pb::GetVectorBackendRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        cal.num_vectors, 3_000,
        "restarted node lost vectors (pid was {earlier_pid})"
    );
    assert_eq!(
        pipestream_search::harness::reported_calibration(&cal).0,
        shift,
        "restarted node lost its calibration"
    );
}

/// Whether the shard at `path` has a published segment catalog.
fn sealed(path: &Path) -> bool {
    pipestream_search::node::segments_root(path)
        .join("segments.json")
        .exists()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ingest_across_processes_is_lossless_and_persistent() {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("turbovec_mp_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let shard0_path = dir.join("shard-0.tv");
    let shard1_path = dir.join("shard-1.tv");

    // Held until the test ends: each process binds its own by number, node
    // 1 twice.
    let [held0, held1, held_coord] = std::array::from_fn(|_| common::held_port::hold());
    let (p0, p1) = (held0.addr.port(), held1.addr.port());
    let node0 = held0.addr.to_string();
    let node1 = held1.addr.to_string();
    let coord = held_coord.addr;

    let proc0 = Proc::spawn(&node_args(p0, &shard0_path, 0));
    let mut proc1 = Proc::spawn(&node_args(p1, &shard1_path, SHARD_VECTORS as u64));
    let _procc = Proc::spawn(&[
        "--role=coordinator".into(),
        format!("--coord-listen={coord}"),
        format!("--nodes={node0},{node1}"),
    ]);
    wait_ready(&node0).await;
    wait_ready(&node1).await;

    let corpus = unit_vectors(2 * SHARD_VECTORS, DIM, 0x9C33_0001);
    let (shift, scale) = seed_calibration([&node0, &node1], &corpus).await;

    // Ingest disjoint halves over the wire.
    let (half0, half1) = corpus.split_at(SHARD_VECTORS * DIM);
    let resp0 = add_vectors(&format!("http://{node0}"), half0.to_vec()).await;
    let resp1 = add_vectors(&format!("http://{node1}"), half1.to_vec()).await;
    assert_eq!((resp0.added, resp0.total, resp0.first_id), (3000, 3000, 0));
    assert_eq!(
        (resp1.added, resp1.total, resp1.first_id),
        (3000, 3000, 3000)
    );

    // Monolithic reference: same corpus, same calibration.
    let monolithic =
        pipestream_search::harness::build_monolithic(&corpus, DIM, BIT_WIDTH, &shift, &scale);
    let coord_http = format!("http://{coord}");
    assert_lossless(&coord_http, &monolithic, "after ingest").await;

    // Flush works on demand (node 0) ...
    let flushed = NodeServiceClient::connect(format!("http://{node0}"))
        .await
        .unwrap()
        .flush(FlushRequest {})
        .await
        .unwrap()
        .into_inner();
    assert!(flushed.written && flushed.num_vectors == 3_000);
    assert!(sealed(&shard0_path));

    // ... and save-on-shutdown persists node 1: SIGTERM, restart, re-verify.
    assert!(!sealed(&shard1_path), "no flush expected before shutdown");
    let pid = proc1.pid();
    proc1.terminate();
    assert!(sealed(&shard1_path), "save-on-shutdown wrote no catalog");

    proc1 = Proc::spawn(&node_args(p1, &shard1_path, SHARD_VECTORS as u64));
    wait_ready(&node1).await;
    assert_restored(&node1, &shift, pid).await;
    assert_lossless(&coord_http, &monolithic, "after restart").await;

    drop(proc0);
    drop(proc1);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A directory for the files of one test.
fn test_dir(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("turbovec_mp_{name}_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// The answer to a write, which is sent again until the shard takes writes. Under
/// a control plane that begins with the first lease that names the shard.
async fn once_it_takes_writes<T, F>(write: impl Fn() -> F) -> T
where
    F: std::future::Future<Output = Result<tonic::Response<T>, tonic::Status>>,
{
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let refused = match write().await {
            Ok(answer) => return answer.into_inner(),
            Err(refused) => refused,
        };
        let early = [
            "has no lease from its control plane yet",
            "does not name this node",
        ];
        let is_early = early.iter().any(|why| refused.message().contains(why));
        assert!(is_early, "{refused}");
        assert!(Instant::now() < deadline, "{refused}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Write a document to the shard at `addr`, which is served by the process
/// that `args` start, and its vector after a stop and a start of it. The next
/// process has the document back on its own, and the one after that has no
/// more to say about it.
async fn write_a_row_over_a_restart(dir: &Path, args: &[String], addr: &str) {
    let node = format!("http://{addr}");
    let reports = dir.join("reports.txt");
    let first = Proc::spawn_reporting(args, std::fs::File::create(&reports).unwrap());
    wait_ready(addr).await;
    let mut client = NodeServiceClient::connect(node.clone()).await.unwrap();
    // Without it the shard would be one for documents alone.
    let calibration = pipestream_search::harness::embedded_backend_request(
        DIM,
        BIT_WIDTH,
        &[0.0; DIM],
        &[1.0; DIM],
    );
    once_it_takes_writes(|| {
        let (mut client, calibration) = (client.clone(), calibration.clone());
        async move { client.configure_vector_backend(calibration).await }
    })
    .await;
    let document = AddDocumentsRequest {
        text: "one row in two calls".into(),
        analysis: Some(pipestream_search::analyzer::body_spec()),
        ..Default::default()
    };
    let documents = tokio_stream::iter([document]);
    let added = client.add_documents(documents).await.unwrap().into_inner();
    assert_eq!((added.first_id, added.added), (0, 1));
    drop(client);
    first.terminate();
    let report = std::fs::read_to_string(&reports).unwrap();
    let kept = "shutdown: the log keeps 1 rows of ";
    assert!(report.contains(kept), "{report}");

    let second = Proc::spawn(args);
    wait_ready(addr).await;
    let mut client = NodeServiceClient::connect(node).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let health = client.health(HealthRequest {}).await.unwrap().into_inner();
        assert_eq!(health.document_slots, 1, "counted from the start on");
        if health.bm25_docs == 1 {
            break;
        }
        assert!(Instant::now() < deadline, "no write asked for it");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let added = once_it_takes_writes(|| {
        let client = client.clone();
        let vectors = AddVectorsRequest::vectors_only(
            unit_vectors(1, DIM, 0x9C33_2000),
            0,
            "multiprocess-unit-vectors",
        );
        async move {
            pipestream_search::harness::add_vectors(&client, tokio_stream::iter([vectors])).await
        }
    });
    let row = added.await.first_id;
    assert_eq!(row, 0);
    let request = GetDocumentsRequest {
        doc_ids: vec![row],
        ..Default::default()
    };
    let read = client.get_documents(request).await.unwrap().into_inner();
    assert_eq!(read.documents[0].text, "one row in two calls");
    drop(client);
    second.terminate();

    let third = Proc::spawn_reporting(args, std::fs::File::create(&reports).unwrap());
    wait_ready(addr).await;
    drop(third);
    let report = std::fs::read_to_string(&reports).unwrap();
    assert!(report.contains("wal: logging to "), "{report}");
    assert!(!report.contains("kept-rows"), "{report}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_finds_its_vector_in_the_next_process() {
    let dir = test_dir("row");
    let held = held_port::hold();
    let port = held.addr.port();
    let mut args = node_args(port, &dir.join("shard.tv"), 0);
    args.push("--analysis-addr=native".into());
    write_a_row_over_a_restart(&dir, &args, &format!("127.0.0.1:{port}")).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The caller of a compaction can go away while it runs. A stop does not wait
/// for it then, and the next process has every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_beside_a_compaction_ends() {
    const ROWS: usize = 6_000;
    let dir = test_dir("compaction");
    let held = held_port::hold();
    let port = held.addr.port();
    let mut args = node_args(port, &dir.join("shard.tv"), 0);
    args.push("--analysis-addr=native".into());
    let addr = format!("127.0.0.1:{port}");
    let node = format!("http://{addr}");
    let reports = dir.join("reports.txt");
    let first = Proc::spawn_reporting(&args, std::fs::File::create(&reports).unwrap());
    wait_ready(&addr).await;
    let mut client = NodeServiceClient::connect(node.clone()).await.unwrap();
    let vectors = unit_vectors(ROWS, DIM, 0x9C33_3000);
    let (shift, scale) = common::fit_calibration(DIM, BIT_WIDTH, &vectors[..2_000 * DIM]);
    let calibration =
        pipestream_search::harness::embedded_backend_request(DIM, BIT_WIDTH, &shift, &scale);
    client.configure_vector_backend(calibration).await.unwrap();
    add_vectors(&node, vectors).await;
    client.flush(FlushRequest {}).await.unwrap();

    let compaction = tokio::spawn(async move {
        let request = CompactShardRequest::default();
        client.compact_shard(request).await
    });
    let deadline = Instant::now() + Duration::from_secs(60);
    // What it reads from the log is written then, and the cutover is next.
    while !std::fs::read_to_string(&reports)
        .unwrap()
        .contains("child 63:")
    {
        assert!(!compaction.is_finished(), "{:?}", compaction.await);
        assert!(Instant::now() < deadline, "the compaction is not that far");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    compaction.abort();
    first.terminate();

    let _second = Proc::spawn(&args);
    wait_ready(&addr).await;
    let mut client = NodeServiceClient::connect(node).await.unwrap();
    let health = client.health(HealthRequest {}).await.unwrap().into_inner();
    assert_eq!(health.num_vectors, ROWS as u64);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Node `a` has the primary copy of the shard `placed` at `port`. The plane has
/// that from an earlier process of the node.
async fn report_as_primary(control: u16, configured: u16, port: u16) {
    let control = format!("127.0.0.1:{control}");
    wait_ready(&control).await;
    let plane = ClusterControlClient::connect(format!("http://{control}"));
    let mut plane = plane.await.unwrap();
    let node = RegisterNodeRequest {
        node_id: "a".into(),
        // That of its first shard, as the node says it. No other gets the id
        // while the lease lasts.
        addr: format!("http://127.0.0.1:{configured}"),
        ..Default::default()
    };
    let lease = plane.register_node(node).await.unwrap().into_inner();
    let copy = ShardReplicaState {
        shard_id: "placed".into(),
        node_id: lease.node_id.clone(),
        addr: format!("http://127.0.0.1:{port}"),
        role: ShardReplicaRole::Primary as i32,
        hash_hi: u64::MAX,
        ready: true,
        ..Default::default()
    };
    let report = ReportShardRequest {
        node_id: lease.node_id,
        lease_token: lease.lease_token,
        replica: Some(copy),
        number: 1,
        ..Default::default()
    };
    plane.report_shard(report).await.unwrap();
}

/// A row of a shard that the node agent placed, over a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_of_a_placed_shard_finds_its_vector_in_the_next_process() {
    let dir = test_dir("placed_row");
    let held = [held_port::hold(), held_port::hold(), held_port::hold()];
    let [control, configured, port] = held.each_ref().map(|held| held.addr.port());
    let shard_map = dir.join("shards.toml");
    let map = format!(
        "generation = 1\n[[shards]]\naddr = \"127.0.0.1:{configured}\"\nhash_lo = 0\nhash_hi = {}\n",
        u64::MAX
    );
    std::fs::write(&shard_map, map).unwrap();
    let _control = Proc::spawn(&[
        "--role=coordinator".into(),
        format!("--coord-listen=127.0.0.1:{control}"),
        format!("--shard-map={}", shard_map.display()),
        format!("--control-state={}", dir.join("control.json").display()),
    ]);
    let placed = PlacedShard {
        shard_id: "placed".into(),
        port,
        hash_hi: u64::MAX,
        ready: true,
        leads: true,
        open: true,
        ..Default::default()
    };
    report_as_primary(control, configured, port).await;
    let data = dir.join("data");
    let place = data.join("unnamed/shards/placed");
    std::fs::create_dir_all(&place).unwrap();
    placed.write(&place).unwrap();
    let mut args = node_args(configured, &dir.join("shard.tv"), 0);
    args.extend([
        "--analysis-addr=native".into(),
        "--node-id=a".into(),
        format!("--control-addr=http://127.0.0.1:{control}"),
        "--failure-domain=rack".into(),
        format!("--data-dir={}", data.display()),
    ]);
    write_a_row_over_a_restart(&dir, &args, &format!("127.0.0.1:{port}")).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The row the vectors went to.
async fn add_vectors_in_one_call(
    client: &mut NodeServiceClient<tonic::transport::Channel>,
    vectors: Vec<f32>,
) -> u64 {
    // The model the nodes of this file state (`node_args`).
    let request = AddVectorsRequest::vectors_only(vectors, 0, "multiprocess-unit-vectors");
    let added =
        pipestream_search::harness::add_vectors(client, tokio_stream::iter([request])).await;
    added.unwrap().into_inner().first_id
}
