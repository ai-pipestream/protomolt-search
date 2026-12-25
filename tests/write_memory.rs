//! The memory a node spends on rows in no segment yet
//! (`docs/immutable-segments.md`): one limit over every shard, writes that
//! wait or are refused at it, and no row lost either way.

mod common;
#[path = "common/dir.rs"]
mod dir;

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use pipestream_search::harness;
use pipestream_search::node::{segments_root, NodeConfig, WriteMemory};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, FlushRequest, GetDocumentsRequest, HealthRequest,
};
use pipestream_search::segments::OpenedSegmentSet;
use tonic::transport::Channel;
use tonic::{Code, Status};

const DIM: usize = 32;

fn config(path: Option<&Path>, analysis: &str, memory: &WriteMemory) -> NodeConfig {
    NodeConfig {
        vector_embedding: harness::test_embedding(DIM),
        index_path: path.map(Path::to_path_buf),
        analysis_addr: Some(analysis.to_string()),
        wal: false,
        // Only the memory limit seals.
        seal_tail_docs: 0,
        write_memory: memory.clone(),
        ..Default::default()
    }
}

async fn connect(config: NodeConfig) -> NodeServiceClient<Channel> {
    let (addr, _server) = common::start_empty_node(config).await;
    NodeServiceClient::connect(addr).await.unwrap()
}

/// `words` words no other row has, after its own number.
fn document(row: usize, words: usize) -> AddDocumentsRequest {
    let words: Vec<String> = (0..words).map(|w| format!("r{row}w{w}")).collect();
    AddDocumentsRequest {
        text: format!("row{row} {}", words.join(" ")),
        ..Default::default()
    }
}

async fn add_documents(
    client: &mut NodeServiceClient<Channel>,
    rows: std::ops::Range<usize>,
    words: usize,
) -> Result<u64, Status> {
    let documents = rows.map(move |row| document(row, words));
    let response = client.add_documents(tokio_stream::iter(documents)).await?;
    Ok(response.into_inner().added)
}

async fn add_vectors(client: &mut NodeServiceClient<Channel>, rows: usize) -> Result<u64, Status> {
    let vectors = harness::unit_vectors(rows, DIM, 0xADD);
    let batch = AddVectorsRequest::vectors_only(vectors, DIM as u32);
    let response = client.add_vectors(tokio_stream::iter([batch])).await?;
    Ok(response.into_inner().added)
}

async fn configure_vectors(client: &mut NodeServiceClient<Channel>) {
    let sample = harness::unit_vectors(256, DIM, 0xCA1);
    let (shift, scale) = harness::fit_calibration(DIM, 4, &sample);
    client
        .configure_vector_backend(harness::embedded_backend_request(DIM, 4, &shift, &scale))
        .await
        .unwrap();
}

/// Every row below `rows` reads back as the document it was sent as.
async fn assert_rows(client: &mut NodeServiceClient<Channel>, rows: usize, words: usize) {
    let request = GetDocumentsRequest {
        doc_ids: (0..rows as u64).collect(),
        ..Default::default()
    };
    let response = client.get_documents(request).await.unwrap().into_inner();
    assert_eq!(response.documents.len(), rows);
    for (row, held) in response.documents.iter().enumerate() {
        assert_eq!(held.text, document(row, words).text);
    }
}

async fn document_slots(client: &mut NodeServiceClient<Channel>) -> u64 {
    let health = client.health(HealthRequest {}).await.unwrap();
    health.into_inner().document_slots
}

fn assert_refused(outcome: Result<u64, Status>, reason: &str) {
    let status = outcome.expect_err("a write past the limit");
    assert_eq!(status.code(), Code::ResourceExhausted, "{status}");
    for part in ["--write-memory-bytes", reason] {
        assert!(status.message().contains(part), "{status}");
    }
}

/// Eight shards load at once under a limit that a fraction of one shard's
/// rows fills. Six of them send documents and their vectors in turn, so that
/// their tails can be written out only at the moments the two agree.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_shards_loading_at_once_stay_under_one_limit() {
    const SHARDS: usize = 8;
    const CALLS: usize = 10;
    const ROWS: usize = 30;
    const WORDS: usize = 10;
    const LIMIT: u64 = 2 << 20;
    let dir = dir::tempdir("write-memory-shards");
    let (analysis, _sidecar) = harness::mock_analysis::start_mock_analysis().await;
    let memory = WriteMemory::with_limit(LIMIT);
    let loading = Arc::new(AtomicBool::new(true));
    let watcher = tokio::spawn({
        let (memory, loading) = (memory.clone(), Arc::clone(&loading));
        async move {
            let mut peak = 0;
            while loading.load(Ordering::Relaxed) {
                let held = memory.usage();
                peak = peak.max(held.unsealed_bytes + held.in_flight_bytes);
                tokio::time::sleep(std::time::Duration::from_micros(200)).await;
            }
            peak
        }
    });
    let mut loads = tokio::task::JoinSet::new();
    for shard in 0..SHARDS {
        let path = dir.join(format!("shard-{shard}.tv"));
        let config = config(Some(&path), &analysis, &memory);
        loads.spawn(async move {
            let mut client = connect(config).await;
            let with_vectors = shard % 4 != 0;
            if with_vectors {
                configure_vectors(&mut client).await;
            }
            for call in 0..CALLS {
                let rows = call * ROWS..(call + 1) * ROWS;
                let added = add_documents(&mut client, rows, WORDS).await;
                assert_eq!(added.unwrap(), ROWS as u64);
                if with_vectors {
                    assert_eq!(add_vectors(&mut client, ROWS).await.unwrap(), ROWS as u64);
                }
            }
            (path, client)
        });
    }
    let shards = loads.join_all().await;
    loading.store(false, Ordering::Relaxed);
    let peak = watcher.await.unwrap();
    let held = memory.usage();
    assert!(held.early_seals > 0, "{held:?}");
    assert_eq!((held.refused, held.in_flight_bytes), (0, 0));
    // Each stream may hold one document the limit had no room for.
    let document = 64 << 10;
    assert!(peak <= LIMIT + SHARDS as u64 * document, "peak {peak}");
    for (path, mut client) in shards {
        assert_rows(&mut client, CALLS * ROWS, WORDS).await;
        client.flush(FlushRequest {}).await.unwrap();
        assert_rows(&mut client, CALLS * ROWS, WORDS).await;
        assert!(!OpenedSegmentSet::open(segments_root(&path))
            .unwrap()
            .is_empty());
    }
    let empty = memory.usage().unsealed_bytes;
    assert!(empty < 64 << 10, "{empty} bytes left with every row sealed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_document_larger_than_the_limit_gets_in_between_others() {
    const WORDS: usize = 5_000;
    let dir = dir::tempdir("write-memory-long");
    let (analysis, _sidecar) = harness::mock_analysis::start_mock_analysis().await;
    let memory = WriteMemory::with_limit(100_000);
    let path = dir.join("shard.tv");
    let mut client = connect(config(Some(&path), &analysis, &memory)).await;
    assert_eq!(add_documents(&mut client, 0..3, WORDS).await.unwrap(), 3);
    assert_rows(&mut client, 3, WORDS).await;
    let held = memory.usage();
    assert!(held.unsealed_bytes > 100_000, "{held:?}");
    // One by one: each was written out before the next went in.
    assert_eq!((held.early_seals, held.refused), (2, 0));
    client.flush(FlushRequest {}).await.unwrap();
    assert_rows(&mut client, 3, WORDS).await;
    assert_eq!(
        OpenedSegmentSet::open(segments_root(&path)).unwrap().len(),
        3
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn documents_that_wait_for_vectors_are_refused_until_those_come() {
    let dir = dir::tempdir("write-memory-vectors");
    let (analysis, _sidecar) = harness::mock_analysis::start_mock_analysis().await;
    let memory = WriteMemory::with_limit(300_000);
    let path = dir.join("shard.tv");
    let mut client = connect(config(Some(&path), &analysis, &memory)).await;
    configure_vectors(&mut client).await;
    assert_refused(
        add_documents(&mut client, 0..1_000, 40).await,
        "wait for the vectors",
    );
    // What went in before the refusal stays, and its vectors get in though
    // the node is at its limit.
    let rows = document_slots(&mut client).await as usize;
    assert!(rows > 0 && rows < 1_000, "{rows} rows");
    assert_rows(&mut client, rows, 40).await;
    assert_refused(
        add_documents(&mut client, rows..rows + 100, 40).await,
        "wait for the vectors",
    );
    let rows = document_slots(&mut client).await as usize;
    assert_eq!(add_vectors(&mut client, rows).await.unwrap(), rows as u64);
    assert_eq!(
        add_documents(&mut client, rows..rows + 5, 40)
            .await
            .unwrap(),
        5
    );
    assert_eq!(add_vectors(&mut client, 5).await.unwrap(), 5);
    assert_rows(&mut client, rows + 5, 40).await;
    assert_eq!(memory.usage().refused, 2);
}

/// A shard with no index path has nowhere to write its rows, and what it
/// holds counts against the shards beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_that_keeps_its_rows_in_memory_is_refused_at_the_limit() {
    let dir = dir::tempdir("write-memory-heap");
    let (analysis, _sidecar) = harness::mock_analysis::start_mock_analysis().await;
    let memory = WriteMemory::with_limit(300_000);
    let mut heap = connect(config(None, &analysis, &memory)).await;
    assert_refused(
        add_documents(&mut heap, 0..1_000, 40).await,
        "no index path",
    );
    let rows = document_slots(&mut heap).await as usize;
    assert_rows(&mut heap, rows, 40).await;
    let path = dir.join("shard.tv");
    let mut beside = connect(config(Some(&path), &analysis, &memory)).await;
    assert_refused(
        add_documents(&mut beside, 0..1_000, 40).await,
        "no index path",
    );
    // One batch may pass the limit, as one document may; the next may not.
    let mut vectors = connect(config(None, &analysis, &memory)).await;
    let _ = add_vectors(&mut vectors, 4_000).await;
    assert_refused(add_vectors(&mut vectors, 1).await, "no index path");
}

/// A tail that cannot be written out is passed over for the next one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_seal_does_not_stop_the_other_shards() {
    let dir = dir::tempdir("write-memory-failed");
    let (analysis, _sidecar) = harness::mock_analysis::start_mock_analysis().await;
    let memory = WriteMemory::with_limit(1_000_000);
    let broken = dir.join("broken.tv");
    let mut first = connect(config(Some(&broken), &analysis, &memory)).await;
    add_documents(&mut first, 0..15, 40).await.unwrap();
    let held = memory.usage().unsealed_bytes;
    assert!(held < 500_000, "{held}");
    // A file where the catalog's directory was: nothing can be staged.
    std::fs::remove_dir_all(segments_root(&broken)).unwrap();
    std::fs::write(segments_root(&broken), b"").unwrap();

    let path = dir.join("shard.tv");
    let mut second = connect(config(Some(&path), &analysis, &memory)).await;
    assert_eq!(add_documents(&mut second, 0..400, 40).await.unwrap(), 400);
    assert_rows(&mut second, 400, 40).await;
    assert_rows(&mut first, 15, 40).await;
    assert!(memory.usage().early_seals > 0);
}
