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
    AddDocumentsRequest, AddVectorsRequest, CompactShardRequest, FlushRequest, GetDocumentsRequest,
    HealthRequest,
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
    let batch = AddVectorsRequest::vectors_only(vectors, DIM as u32, harness::TEST_MODEL);
    let response =
        pipestream_search::harness::add_vectors(client, tokio_stream::iter([batch])).await?;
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
    let (loading, watcher) = watch_peak(&memory);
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

/// The most `memory` holds at once until the returned watch is told to stop.
fn watch_peak(memory: &WriteMemory) -> (Arc<AtomicBool>, tokio::task::JoinHandle<u64>) {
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
    (loading, watcher)
}

/// A stream whose documents each fill the limit holds few of them at a time:
/// it applies what it has in flight before it takes another. The analysis
/// answers no document before its session closes, so a stream that only
/// waited for the answers would take in all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_at_the_limit_applies_what_it_holds_first() {
    const WORDS: usize = 5_000;
    const ROWS: usize = 24;
    let dir = dir::tempdir("write-memory-settle");
    let (analysis, _sidecar) = harness::mock_analysis::start_mock_analysis_batching().await;
    let memory = WriteMemory::with_limit(100_000);
    let path = dir.join("shard.tv");
    let mut client = connect(config(Some(&path), &analysis, &memory)).await;
    assert_eq!(add_documents(&mut client, 0..1, WORDS).await.unwrap(), 1);
    let one = memory.usage().unsealed_bytes;
    let (loading, watcher) = watch_peak(&memory);
    let added = add_documents(&mut client, 1..ROWS, WORDS).await.unwrap();
    assert_eq!(added, ROWS as u64 - 1);
    loading.store(false, Ordering::Relaxed);
    let peak = watcher.await.unwrap();
    // One being sealed, one applied and one received.
    assert!(
        peak <= 4 * one,
        "{peak} bytes at once, {one} for a document"
    );
    assert_eq!(memory.usage().refused, 0);
    assert_rows(&mut client, ROWS, WORDS).await;
}

/// Past half of the limit a tail is written out while no write waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tail_past_half_of_the_limit_is_written_out_ahead_of_it() {
    const WORDS: usize = 40;
    let dir = dir::tempdir("write-memory-ahead");
    let (analysis, _sidecar) = harness::mock_analysis::start_mock_analysis().await;
    let memory = WriteMemory::with_limit(300_000);
    let path = dir.join("shard.tv");
    let mut client = connect(config(Some(&path), &analysis, &memory)).await;
    let mut rows = 0;
    while memory.usage().unsealed_bytes <= 160_000 {
        assert_eq!(memory.usage().early_seals, 0);
        rows += add_documents(&mut client, rows..rows + 1, WORDS)
            .await
            .unwrap() as usize;
    }
    // The next write finds the tail past half of the limit, and room.
    rows += add_documents(&mut client, rows..rows + 1, WORDS)
        .await
        .unwrap() as usize;
    let sealed = async {
        while memory.usage().early_seals == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    };
    let waited = tokio::time::timeout(std::time::Duration::from_secs(60), sealed).await;
    assert!(waited.is_ok(), "nothing written out: {:?}", memory.usage());
    assert_rows(&mut client, rows, WORDS).await;
}

/// A write that waits for the vectors of the rows before it goes on when
/// those land, not when it gives them up after five seconds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vectors_that_land_wake_the_writes_that_wait_for_them() {
    const WORDS: usize = 5_000;
    let dir = dir::tempdir("write-memory-woken");
    let (analysis, _sidecar) = harness::mock_analysis::start_mock_analysis().await;
    let memory = WriteMemory::with_limit(100_000);
    let path = dir.join("shard.tv");
    let mut client = connect(config(Some(&path), &analysis, &memory)).await;
    configure_vectors(&mut client).await;
    assert_eq!(add_documents(&mut client, 0..1, WORDS).await.unwrap(), 1);
    let beside = dir.join("beside.tv");
    let mut beside = connect(config(Some(&beside), &analysis, &memory)).await;
    let waiting = tokio::spawn(async move {
        let started = std::time::Instant::now();
        let added = add_documents(&mut beside, 0..1, 10).await;
        (added, started.elapsed())
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(!waiting.is_finished(), "{:?}", memory.usage());
    assert_eq!(add_vectors(&mut client, 1).await.unwrap(), 1);
    let (added, took) = waiting.await.unwrap();
    assert_eq!(added.unwrap(), 1);
    assert!(took < std::time::Duration::from_secs(4), "{took:?}");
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

/// At the limit, the vectors that documents wait for are taken at once: they
/// are what lets the tail be written out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vectors_that_documents_wait_for_get_in_past_the_limit() {
    const WORDS: usize = 5_000;
    let dir = dir::tempdir("write-memory-awaited");
    let (analysis, _sidecar) = harness::mock_analysis::start_mock_analysis().await;
    let memory = WriteMemory::with_limit(100_000);
    let path = dir.join("shard.tv");
    let mut client = connect(config(Some(&path), &analysis, &memory)).await;
    configure_vectors(&mut client).await;
    assert_eq!(add_documents(&mut client, 0..1, WORDS).await.unwrap(), 1);
    let held = memory.usage();
    assert!(held.unsealed_bytes > held.limit_bytes, "{held:?}");
    assert_eq!(add_vectors(&mut client, 1).await.unwrap(), 1);
    assert_rows(&mut client, 1, WORDS).await;
    assert_eq!(memory.usage().refused, 0);
}

/// A tail of documents that ends in a vector alone can be written out once a
/// whole row follows. At the limit the document of that row gets in, and its
/// vector then has the tail written out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_document_behind_a_vector_alone_gets_in_past_the_limit() {
    const WORDS: usize = 5_000;
    let dir = dir::tempdir("write-memory-document-awaited");
    let (analysis, _sidecar) = harness::mock_analysis::start_mock_analysis().await;
    let memory = WriteMemory::with_limit(100_000);
    let path = dir.join("shard.tv");
    let mut client = connect(config(Some(&path), &analysis, &memory)).await;
    configure_vectors(&mut client).await;
    assert_eq!(add_documents(&mut client, 0..1, WORDS).await.unwrap(), 1);
    assert_eq!(add_vectors(&mut client, 2).await.unwrap(), 2);
    let held = memory.usage();
    assert!(held.unsealed_bytes > held.limit_bytes, "{held:?}");
    assert_eq!(held.early_seals, 0, "the last row has no document");
    assert_eq!(add_documents(&mut client, 1..2, WORDS).await.unwrap(), 1);
    assert_eq!(document_slots(&mut client).await, 3);
    assert_eq!(add_vectors(&mut client, 1).await.unwrap(), 1);
    let held = memory.usage();
    assert_eq!(
        (held.unsealed_bytes, held.early_seals, held.refused),
        (0, 1, 0)
    );
}

/// Documents that were flushed without vectors end the vectors of a shard, so
/// the ones after them wait for none and are written out at the limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn documents_that_can_get_no_vectors_are_written_out_at_the_limit() {
    const WORDS: usize = 40;
    let dir = dir::tempdir("write-memory-documents-alone");
    let (analysis, _sidecar) = harness::mock_analysis::start_mock_analysis().await;
    let memory = WriteMemory::with_limit(300_000);
    let path = dir.join("shard.tv");
    let mut client = connect(config(Some(&path), &analysis, &memory)).await;
    configure_vectors(&mut client).await;
    assert_eq!(add_documents(&mut client, 0..5, WORDS).await.unwrap(), 5);
    client.flush(FlushRequest {}).await.unwrap();
    let added = add_documents(&mut client, 5..1_000, WORDS).await;
    assert_eq!(added.unwrap(), 995);
    assert_rows(&mut client, 1_000, WORDS).await;
    let held = memory.usage();
    assert_eq!(held.refused, 0);
    assert!(held.early_seals > 1, "{held:?}");
}

/// Vectors that complete a tail past half of the limit have it written out
/// before the next document can make it wait for vectors again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tail_its_vectors_complete_is_written_out_then() {
    const WORDS: usize = 40;
    let dir = dir::tempdir("write-memory-complete");
    let (analysis, _sidecar) = harness::mock_analysis::start_mock_analysis().await;
    let memory = WriteMemory::with_limit(300_000);
    let path = dir.join("shard.tv");
    let mut client = connect(config(Some(&path), &analysis, &memory)).await;
    configure_vectors(&mut client).await;
    let mut rows = 0;
    while memory.usage().unsealed_bytes <= 160_000 {
        rows += add_documents(&mut client, rows..rows + 1, WORDS)
            .await
            .unwrap() as usize;
    }
    assert_eq!(memory.usage().early_seals, 0, "documents wait for vectors");
    assert_eq!(add_vectors(&mut client, rows).await.unwrap(), rows as u64);
    let held = memory.usage();
    assert_eq!((held.early_seals, held.refused), (1, 0));
    assert!(held.unsealed_bytes < 32_000, "{held:?}");
    assert_rows(&mut client, rows, WORDS).await;
}

/// A shard is compacted while it and another one load under a limit that a
/// few of their calls fill. The compaction takes the seals that come while it
/// runs, and the rows it holds a copy of keep no write waiting for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_is_compacted_while_a_node_loads_under_its_limit() {
    const ROWS: usize = 400;
    const CALL: usize = 20;
    const WORDS: usize = 20;
    let dir = dir::tempdir("write-memory-compaction");
    let (analysis, _sidecar) = harness::mock_analysis::start_mock_analysis().await;
    let memory = WriteMemory::with_limit(1 << 20);
    let mut shards = Vec::new();
    for shard in 0..2 {
        let path = dir.join(format!("shard-{shard}.tv"));
        let mut client = connect(NodeConfig {
            wal: true,
            wal_buckets: 4,
            ..config(Some(&path), &analysis, &memory)
        })
        .await;
        configure_vectors(&mut client).await;
        for from in (0..ROWS).step_by(CALL) {
            add_block(&mut client, from..from + CALL, WORDS).await;
        }
        shards.push(client);
    }
    let compacted = Arc::new(AtomicBool::new(false));
    let loads: Vec<_> = shards
        .iter()
        .map(|client| {
            let (mut client, compacted) = (client.clone(), Arc::clone(&compacted));
            tokio::spawn(async move {
                let mut rows = ROWS;
                while !compacted.load(Ordering::Relaxed) {
                    add_block(&mut client, rows..rows + CALL, WORDS).await;
                    rows += CALL;
                }
                rows
            })
        })
        .collect();
    let mut client = shards[0].clone();
    let outcome = loop {
        let outcome = client.compact_shard(CompactShardRequest::default()).await;
        match &outcome {
            // It starts only where every document has its vector.
            Err(status) if status.message().contains("row boundary") => {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            _ => break outcome,
        }
    };
    compacted.store(true, Ordering::Relaxed);
    let report = outcome.unwrap().into_inner();
    assert!(report.rows_after >= ROWS as u64, "{report:?}");
    let held = memory.usage();
    assert!(held.early_seals > 0, "{held:?}");
    assert_eq!(held.refused, 0, "{held:?}");
    for (mut client, load) in shards.into_iter().zip(loads) {
        let rows = load.await.unwrap();
        assert!(rows > ROWS, "nothing was written meanwhile");
        // A compaction gives the rows new ids.
        let request = GetDocumentsRequest {
            doc_ids: (0..rows as u64).collect(),
            ..Default::default()
        };
        let held = client.get_documents(request).await.unwrap().into_inner();
        let mut texts: Vec<_> = held.documents.into_iter().map(|d| d.text).collect();
        let mut sent: Vec<_> = (0..rows).map(|row| document(row, WORDS).text).collect();
        texts.sort();
        sent.sort();
        assert!(texts == sent, "{} of {rows} rows", texts.len());
    }
}

/// A block of documents, then their vectors.
async fn add_block(
    client: &mut NodeServiceClient<Channel>,
    rows: std::ops::Range<usize>,
    words: usize,
) {
    let count = rows.len();
    let added = add_documents(client, rows, words).await.unwrap();
    assert_eq!(added, count as u64);
    assert_eq!(add_vectors(client, count).await.unwrap(), count as u64);
}
