//! How many files a shard keeps open: bounded by its log's buckets however
//! long it serves, and none once it is closed. And how many its server may.
#![cfg(target_os = "linux")]

mod common;

use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use pipestream_search::harness::{embedded_backend_request, test_embedding, TEST_MODEL};
use pipestream_search::node::NodeConfig;
use pipestream_search::open_files::needed_by_logs;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, CompactShardRequest, FlushRequest,
};
use pipestream_search::test_support::{without_core_files, ForkGuarded as _};
use tonic::{transport::Channel, Code};

use common::mock::start_mock_analysis;
use common::{fit_calibration, start_empty_node, unit_vectors, BIT_WIDTH, DIM};

#[path = "common/dir.rs"]
mod dir;
use dir::tempdir;

/// The files below `dir` that this process has open, deleted ones too.
fn open_below(dir: &Path) -> Vec<String> {
    let dir = dir.canonicalize().unwrap();
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .flatten()
        .filter_map(|entry| std::fs::read_link(entry.path()).ok())
        .filter(|file| file.starts_with(&dir))
        .map(|file| file.to_string_lossy().into_owned())
        .collect()
}

fn config(dir: &Path, analysis: &str) -> NodeConfig {
    NodeConfig {
        index_path: Some(dir.join("shard.tv")),
        analysis_addr: Some(analysis.to_string()),
        wal: true,
        vector_embedding: test_embedding(DIM),
        ..Default::default()
    }
}

async fn add_rows(client: &mut NodeServiceClient<Channel>, from: usize, rows: usize) {
    let documents: Vec<_> = (from..from + rows)
        .map(|i| AddDocumentsRequest {
            text: format!("row{i} common"),
            ..Default::default()
        })
        .collect();
    let added = client
        .add_documents(tokio_stream::iter(documents))
        .await
        .unwrap()
        .into_inner();
    let vectors = AddVectorsRequest::vectors_only(
        unit_vectors(rows, DIM, from as u64),
        DIM as u32,
        TEST_MODEL,
    )
    .beside(added.first_row);
    client
        .add_vectors(tokio_stream::iter([vectors]))
        .await
        .unwrap();
}

/// Watches how many files below a folder are open.
struct Watch {
    dir: PathBuf,
    most: Arc<AtomicUsize>,
    over: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Watch {
    fn over(dir: &Path) -> Self {
        let (most, over) = (
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
        );
        let (seen, stop, below) = (most.clone(), over.clone(), dir.to_path_buf());
        let thread = std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                seen.fetch_max(open_below(&below).len(), Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        Self {
            dir: dir.to_path_buf(),
            most,
            over,
            thread: Some(thread),
        }
    }

    /// The most files open at once since the last call.
    fn most(&self) -> usize {
        self.most
            .swap(0, Ordering::Relaxed)
            .max(open_below(&self.dir).len())
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.over.store(true, Ordering::Relaxed);
        self.thread.take().unwrap().join().unwrap();
    }
}

/// Compact the shard while another client writes and flushes.
async fn compact_under_writes(client: &mut NodeServiceClient<Channel>, from: usize) {
    let done = Arc::new(AtomicBool::new(false));
    let (mut beside, stop) = (client.clone(), done.clone());
    let writer = tokio::spawn(async move {
        let mut from = from;
        // A writer without an end could keep the compaction from its own.
        for _ in 0..30 {
            if stop.load(Ordering::Relaxed) {
                break;
            }
            add_rows(&mut beside, from, 40).await;
            from += 40;
            beside.flush(FlushRequest {}).await.unwrap();
        }
    });
    // It refuses while the writer's documents wait for their vectors.
    let deadline = Instant::now() + Duration::from_secs(60);
    while let Err(refused) = client.compact_shard(CompactShardRequest::default()).await {
        assert_eq!(refused.code(), Code::FailedPrecondition, "{refused}");
        assert!(Instant::now() < deadline, "never compacted: {refused}");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    done.store(true, Ordering::Relaxed);
    writer.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_holds_its_logs_files_open_and_gives_them_back() {
    let dir = tempdir("shard");
    let (analysis, _analysis) = start_mock_analysis().await;
    let (addr, server) = start_empty_node(config(&dir, &analysis)).await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let (shift, scale) = fit_calibration(DIM, BIT_WIDTH, &unit_vectors(2_000, DIM, 1));
    client
        .configure_vector_backend(embedded_backend_request(DIM, BIT_WIDTH, &shift, &scale))
        .await
        .unwrap();
    let watch = Watch::over(&dir);
    let buckets = NodeConfig::default().wal_buckets;
    let most = needed_by_logs([buckets]) as usize;
    for round in 0..3 {
        add_rows(&mut client, round * 10_000, 500).await;
        client.flush(FlushRequest {}).await.unwrap();
        compact_under_writes(&mut client, round * 10_000 + 500).await;
        let peak = watch.most();
        assert!(peak <= most, "round {round}: {peak} files open, not {most}");
        let rest = open_below(&dir);
        assert!(
            rest.len() <= buckets as usize + 2,
            "round {round}: {} files stay open: {rest:?}",
            rest.len()
        );
    }
    drop(client);
    server.abort();
    let _ = server.await;
    // Its connections and tasks let go of the shard one after the other.
    let deadline = Instant::now() + Duration::from_secs(60);
    while !open_below(&dir).is_empty() {
        let left = open_below(&dir);
        assert!(Instant::now() < deadline, "open after the end: {left:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A serving process, killed when it is dropped.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A node with one shard started after `ulimit <limit>`: what it said until
/// it listened, and its soft limit then.
fn node_started_with(limit: &str, dir: &Path) -> (String, u64) {
    let log = dir.join("node.log");
    let mut node = Server(
        without_core_files("sh")
            .arg("-c")
            .arg(format!("ulimit {limit}; exec \"$0\" \"$@\""))
            .arg(env!("CARGO_BIN_EXE_pipestream-search"))
            .args(["--role=node", "--node-listen=127.0.0.1:0"])
            .arg(format!("--index={}", dir.join("shard.tv").display()))
            .args([
                "--vector-field=vector",
                "--vector-embedding-model=open-files-unit-vectors",
                "--vector-embedding-dims=8",
                "--vector-embedding-similarity=dot_product",
                "--vector-embedding-normalize=false",
            ])
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn_guarded()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let said = std::fs::read_to_string(&log).unwrap();
        if said.contains("NodeService listening on") {
            let limits = std::fs::read_to_string(format!("/proc/{}/limits", node.0.id())).unwrap();
            let files = limits
                .lines()
                .find(|line| line.starts_with("Max open files"));
            let soft = files.unwrap().split_whitespace().nth(3).unwrap();
            return (said, soft.parse().unwrap());
        }
        assert_eq!(node.0.try_wait().unwrap(), None, "the node ended: {said}");
        assert!(Instant::now() < deadline, "no listener: {said}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_server_raises_its_limit_and_says_so() {
    let dir = tempdir("raised");
    let (said, soft) = node_started_with("-Sn 200; ulimit -Hn 2000", &dir);
    assert_eq!(soft, 2000);
    let line = "open files: this process may hold 2000 (it was started with 200)";
    assert!(said.contains(line), "{said}");
    assert!(!said.contains("WARNING: the logs"), "{said}");
}

#[test]
fn a_server_that_may_hold_too_few_files_warns() {
    let dir = tempdir("warned");
    let (said, soft) = node_started_with("-n 200", &dir);
    assert_eq!(soft, 200);
    let needed = needed_by_logs([NodeConfig::default().wal_buckets]);
    let line = format!(
        "WARNING: the logs of the configured shards may hold {needed} files open, more than the \
         200 this process may"
    );
    assert!(said.contains(&line), "{said}");
}
