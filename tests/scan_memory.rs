//! The memory a node spends on keeping sealed vectors ready to scan
//! (`docs/mmap-vectors.md`): one limit over every sealed file of the node,
//! the same answers under any limit, and a count of what did not fit. The
//! tests count arrangements, so none of them depends on timing.

mod common;
#[path = "common/dir.rs"]
mod dir;

use std::path::Path;

use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness;
use pipestream_search::node::{segments_root, NodeConfig};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{AddVectorsRequest, FlushRequest, SearchRequest};
use pipestream_search::segments::OpenedSegmentSet;
use pipestream_search::vector::{ScanMemory, ScanMemoryUse};
use tonic::Request;

const DIM: usize = 64;
/// Rows of each sealed file, and how many files the shard has.
const ROWS: usize = 320;
const FILES: usize = 3;
/// One file arranged: 4-bit codes and a 4-byte scale per row.
const FILE_BYTES: u64 = (ROWS * (DIM / 2 + 4)) as u64;

fn config(path: &Path, memory: &ScanMemory) -> NodeConfig {
    NodeConfig {
        vector_embedding: harness::test_embedding(DIM),
        index_path: Some(path.to_path_buf()),
        wal: false,
        scan_memory: memory.clone(),
        ..Default::default()
    }
}

/// A shard of [`FILES`] sealed files at `path`; returns its rows.
async fn seal_files(path: &Path) -> Vec<f32> {
    let rows = harness::unit_vectors(FILES * ROWS, DIM, 0x5CA4_0001);
    let (shift, scale) = harness::fit_calibration(DIM, 4, &rows);
    let memory = ScanMemory::with_limit(0);
    let (addr, node) = common::start_empty_node(config(path, &memory)).await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    client
        .configure_vector_backend(harness::embedded_backend_request(DIM, 4, &shift, &scale))
        .await
        .unwrap();
    for file in rows.chunks(ROWS * DIM) {
        let batch = AddVectorsRequest::vectors_only(
            file.to_vec(),
            DIM as u32,
            pipestream_search::harness::TEST_MODEL,
        );
        pipestream_search::harness::add_vectors(&client, tokio_stream::iter(vec![batch]))
            .await
            .unwrap();
        assert!(
            client
                .flush(FlushRequest {})
                .await
                .unwrap()
                .into_inner()
                .written
        );
    }
    node.abort();
    assert_eq!(
        OpenedSegmentSet::open(segments_root(path)).unwrap().len(),
        FILES
    );
    rows
}

async fn search(addr: &str, streamed: bool, query: &[f32]) -> Vec<(u64, u32)> {
    let coordinator =
        CoordinatorServiceImpl::new(vec![addr.to_string()]).with_stream_search(streamed);
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: harness::TEST_MODEL.into(),
        k: 50,
        vector: query.to_vec(),
        ..Default::default()
    };
    let response = SearchService::search(&coordinator, Request::new(request)).await;
    let hits = response.unwrap().into_inner().hits;
    hits.iter()
        .map(|h| (h.vector_id, h.score.to_bits()))
        .collect()
}

/// The metrics page sums the limits of the process, this test's and any
/// other's that runs beside it.
fn assert_page_counts_at_least(usage: &ScanMemoryUse) {
    let page = pipestream_search::metrics::render(&[]);
    for (name, least) in [
        ("turbovec_scan_memory_used_bytes", usage.used_bytes),
        ("turbovec_scan_memory_needed_bytes", usage.needed_bytes),
        ("turbovec_scan_memory_kept_total", usage.kept),
        ("turbovec_scan_memory_repeated_total", usage.repeated),
    ] {
        let mut lines = page.lines().filter_map(|line| line.strip_prefix(name));
        let value: u64 = lines.next().unwrap().trim().parse().unwrap();
        assert!(
            value >= least,
            "{name} is {value}, expected {least} or more"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_limit_covers_every_file_and_changes_no_answer() {
    let dir = dir::tempdir("scan-memory-limits");
    let path = dir.join("shard.tv");
    let rows = seal_files(&path).await;
    const SEARCHES: u64 = 6;
    let mut answers = Vec::new();
    for (limit, fitting) in [
        (u64::MAX, 3),
        (3 * FILE_BYTES, 3),
        (3 * FILE_BYTES - 1, 2),
        (0, 0),
    ] {
        let memory = ScanMemory::with_limit(limit);
        let (addr, node) = common::start_opened_node(config(&path, &memory)).await;
        let opened = memory.usage();
        assert_eq!((opened.used_bytes, opened.kept, opened.repeated), (0, 0, 0));
        assert_eq!(opened.needed_bytes, FILES as u64 * FILE_BYTES);
        assert_eq!(
            memory.startup_report().contains("WARNING"),
            opened.needed_bytes > limit,
            "{}",
            memory.startup_report()
        );

        let mut answer = Vec::new();
        for i in 0..SEARCHES as usize {
            let row = i / 2 * 400;
            answer.push(search(&addr, i % 2 == 0, &rows[row * DIM..(row + 1) * DIM]).await);
            assert_eq!(answer[i].len(), 50);
        }
        // The files that fit are arranged by the first search alone, and
        // every search arranges the others.
        assert_eq!(
            memory.usage(),
            ScanMemoryUse {
                used_bytes: fitting * FILE_BYTES,
                needed_bytes: FILES as u64 * FILE_BYTES,
                kept: fitting,
                repeated: SEARCHES * (FILES as u64 - fitting),
            },
            "limit {limit}"
        );
        assert_page_counts_at_least(&memory.usage());
        answers.push(answer);
        node.abort();
    }
    for other in &answers[1..] {
        assert!(*other == answers[0], "a limit changed an answer");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn searches_that_arrive_together_on_cold_files_arrange_them_once() {
    let dir = dir::tempdir("scan-memory-together");
    let path = dir.join("shard.tv");
    let rows = seal_files(&path).await;
    let memory = ScanMemory::with_limit(u64::MAX);
    // Without coalescing every search is a scan of its own.
    let config = NodeConfig {
        coalesce: false,
        scan_parallel: 4,
        ..config(&path, &memory)
    };
    let (addr, node) = common::start_opened_node(config).await;
    let mut searches = tokio::task::JoinSet::new();
    for i in 0..8 {
        let (addr, query) = (addr.clone(), rows[..DIM].to_vec());
        searches.spawn(async move { search(&addr, i % 2 == 0, &query).await });
    }
    let answers = searches.join_all().await;
    assert!(answers.iter().all(|answer| *answer == answers[0]));
    let usage = memory.usage();
    assert_eq!((usage.kept, usage.repeated), (FILES as u64, 0));
    node.abort();
}
