//! Many deep searches at once over one shard, far more than the memory for
//! unread results has room for. A search whose client reads is answered in
//! full, whether it keeps rows, documents or every row there is, and what its
//! client leaves unread for a while is no more than its answer needs.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use pipestream_search::analyzer::{body_spec, TURBO_ANALYSIS_BACKEND};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::exact_vectors::ExactVectorStore;
use pipestream_search::harness::{
    embedded_backend_request, fit_calibration, seeded_index, serve_node, stated_embedding,
    unit_vectors, TEST_MODEL,
};
use pipestream_search::link::NodeLink;
use pipestream_search::node::{NodeConfig, NodeServiceImpl, StreamBacklog};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    stream_search_request, stream_search_response::Payload, AddDocumentsRequest, AddVectorsRequest,
    DeleteDocumentsRequest, DocLineage, QueryStatus, SearchRequest, SearchResponse,
    StartStreamSearch, StreamSearchRequest, StreamSearchResponse, StreamSearchSummary,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Endpoint;
use tonic::{Request, Streaming};

const DIM: usize = 8;
const ROWS: usize = 60_000;
/// Chunks of one document, next to each other.
const CHUNKS: u64 = 4;
const AT_ONCE: usize = 64;
/// The room for unread results: less than two of these searches may leave.
const LIMIT: u64 = 512 * 1024;
/// Bounds waits that end by themselves unless searches wait for each other.
const ANSWERS: Duration = Duration::from_secs(300);

/// `rows` vectors that get better to the end, so that a scan finds nearly
/// every row good enough at first and most of them of no use later.
fn best_last(rows: usize) -> Vec<f32> {
    let query = query();
    let score = |row: &[f32]| -> f32 { row.iter().zip(&query).map(|(a, b)| a * b).sum() };
    let vectors = unit_vectors(rows, DIM, 7);
    let scored = vectors.chunks(DIM).map(|row| (score(row), row));
    let mut scored: Vec<(f32, &[f32])> = scored.collect();
    scored.sort_by(|a, b| a.0.total_cmp(&b.0));
    scored.iter().flat_map(|(_, row)| *row).copied().collect()
}

/// A shard of documents with [`CHUNKS`] rows each, best last.
async fn shard_of_documents(backlog: StreamBacklog) -> NodeServiceImpl {
    let node = NodeServiceImpl::new(
        None,
        NodeConfig {
            stream_backlog: backlog,
            analysis_addr: Some(TURBO_ANALYSIS_BACKEND.into()),
            ..stated_embedding(TEST_MODEL, DIM)
        },
    );
    let sorted = best_last(ROWS);
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(2000, DIM, 7));
    let mut link = NodeLink::local(Arc::new(node.clone()));
    link.configure_vector_backend(embedded_backend_request(DIM, 4, &shift, &scale))
        .await
        .unwrap();
    let documents = (0..ROWS as u64).map(|row| AddDocumentsRequest {
        text: "w".into(),
        analysis: Some(body_spec()),
        lineage: Some(DocLineage {
            parent_id: 1 + row / CHUNKS,
            group_id: 1,
            span_start: 0,
            span_end: 1,
        }),
        ..Default::default()
    });
    link.add_documents(tokio_stream::iter(documents.collect::<Vec<_>>()))
        .await
        .unwrap();
    let vectors = sorted
        .chunks(8192 * DIM)
        .map(|rows| AddVectorsRequest::vectors_only(rows.to_vec(), DIM as u32, TEST_MODEL));
    pipestream_search::harness::add_vectors(&link, tokio_stream::iter(vectors.collect::<Vec<_>>()))
        .await
        .unwrap();
    let exact = ExactVectorStore::from_values(DIM, sorted).unwrap();
    node.with_exact_vectors(Some(exact)).unwrap()
}

/// A shard large enough that a scan sends far more batches than a connection
/// takes unread. Each row is a document of its own.
fn large_shard(backlog: StreamBacklog) -> NodeServiceImpl {
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(2000, DIM, 7));
    let mut index = seeded_index(DIM, 4, &shift, &scale);
    index.add(&best_last(1_000_000), DIM).unwrap();
    index.prepare().unwrap();
    let config = NodeConfig {
        stream_backlog: backlog,
        ..stated_embedding(TEST_MODEL, DIM)
    };
    NodeServiceImpl::new(Some(index), config)
}

fn query() -> Vec<f32> {
    unit_vectors(1, DIM, 9)
}

/// What the client of one stream keeps.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Keep {
    Rows(u32),
    Parents(u32),
    Everything,
}

impl Keep {
    /// Bytes of one row in a batch.
    fn stride(self) -> usize {
        match self {
            Keep::Parents(_) => 20,
            _ => 12,
        }
    }

    fn number(self) -> u32 {
        match self {
            Keep::Rows(number) | Keep::Parents(number) => number,
            Keep::Everything => u32::MAX,
        }
    }
}

/// A stream of the shard at `addr`, over a connection that takes little more
/// than its client has read, with its first message read.
struct Client {
    _requests: mpsc::Sender<StreamSearchRequest>,
    stream: Streaming<StreamSearchResponse>,
    first: StreamSearchResponse,
    stride: usize,
}

impl Client {
    async fn open(addr: &str, exact_fp32_scan: bool, keep: Keep) -> Self {
        let start = StartStreamSearch {
            vector_field: "vector".into(),
            embedding_model: TEST_MODEL.into(),
            vector: query(),
            exact_fp32_scan,
            collapse_parents: matches!(keep, Keep::Parents(_)),
            keep_rows: matches!(keep, Keep::Rows(_)).then(|| keep.number()),
            keep_parents: matches!(keep, Keep::Parents(_)).then(|| keep.number()),
            ..Default::default()
        };
        let (requests, leg) = mpsc::channel(2);
        let start = StreamSearchRequest {
            payload: Some(stream_search_request::Payload::Start(start)),
        };
        requests.send(start).await.unwrap();
        let channel = Endpoint::from_shared(addr.to_string())
            .unwrap()
            .initial_stream_window_size(65_535)
            .initial_connection_window_size(65_535)
            .connect()
            .await
            .unwrap();
        let answer = NodeServiceClient::new(channel)
            .stream_search(ReceiverStream::new(leg))
            .await;
        let mut stream = answer.unwrap().into_inner();
        let first = stream.message().await.unwrap().expect("a first message");
        Self {
            _requests: requests,
            stream,
            first,
            stride: keep.stride(),
        }
    }

    /// Read to the end: the rows as (row, score, parent), and the summary.
    async fn read(mut self) -> (Vec<(u64, f32, u64)>, StreamSearchSummary) {
        let (mut rows, mut summary) = (Vec::new(), None);
        let mut next = Some(self.first);
        while let Some(message) = next {
            assert!(summary.is_none(), "nothing follows the summary");
            match message.payload {
                Some(Payload::Batch(batch)) => rows.extend(unpack(&batch.hits, self.stride)),
                Some(Payload::Summary(done)) => summary = Some(done),
                other => panic!("unexpected message: {other:?}"),
            }
            next = self.stream.message().await.unwrap();
        }
        (rows, summary.expect("a summary"))
    }
}

fn unpack(hits: &[u8], stride: usize) -> Vec<(u64, f32, u64)> {
    hits.chunks(stride)
        .map(|row| {
            let parent = row
                .get(12..20)
                .map_or(0, |parent| u64::from_le_bytes(parent.try_into().unwrap()));
            (
                u64::from_le_bytes(row[..8].try_into().unwrap()),
                f32::from_le_bytes(row[8..12].try_into().unwrap()),
                parent,
            )
        })
        .collect()
}

/// The lowest score of use to the client, by its definition: that of the last
/// row it keeps, or one step under the best of the last document it keeps.
fn lowest(all: &[(u64, f32, u64)], keep: Keep) -> f32 {
    let number = keep.number() as usize;
    let mut scores: Vec<f32> = match keep {
        Keep::Everything => return f32::NEG_INFINITY,
        Keep::Rows(_) => all.iter().map(|row| row.1).collect(),
        Keep::Parents(_) => {
            let mut best: HashMap<u64, f32> = HashMap::new();
            for &(row, score, _) in all {
                let best = best.entry(row / CHUNKS).or_insert(score);
                *best = best.max(score);
            }
            best.into_values().map(f32::next_down).collect()
        }
    };
    scores.sort_by(|a, b| b.total_cmp(a));
    scores[number - 1]
}

/// The rows that score at least `lowest`, best first.
fn from(lowest: f32, rows: &[(u64, f32, u64)]) -> Vec<(u64, u32)> {
    let mut rows: Vec<_> = rows.iter().filter(|row| row.1 >= lowest).collect();
    rows.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    rows.iter().map(|row| (row.0, row.1.to_bits())).collect()
}

/// No client reads until every scan is over. Each scan ends all the same, and
/// leaves no more behind than the client still has a use for, and a bit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scans_whose_clients_all_pause_end_and_leave_little_more_than_their_answers() {
    let backlog = StreamBacklog::letting_go_after(LIMIT, Duration::from_secs(3600));
    let (addr, _server) = serve_node(shard_of_documents(backlog.clone()).await).await;
    let mut deleted = 0;
    for exact in [false, true] {
        let everything = Client::open(&addr, exact, Keep::Everything).await;
        let (all, _) = everything.read().await;
        assert_eq!(all.len() as u64, ROWS as u64 - deleted);
        for keep in [Keep::Rows(8000), Keep::Parents(1500)] {
            let what = format!("exact {exact}, {keep:?}");
            let mut paused = Vec::new();
            for _ in 0..AT_ONCE {
                paused.push(Client::open(&addr, exact, keep).await);
            }
            // A write goes through once no scan holds the shard. It takes the
            // worst row there is.
            delete(&addr, deleted).await;
            deleted += 1;

            let unread = backlog.used();
            // Rows are taken back once 256 KiB wait, so that and one batch.
            let most = 256 * 1024 + 8192 * keep.stride() as u64 + 1024;
            assert!(unread <= AT_ONCE as u64 * most, "{what}: {unread} bytes");

            let lowest = lowest(&all, keep);
            for client in paused {
                let (rows, summary) = client.read().await;
                assert_eq!(summary.status, QueryStatus::Success as i32, "{what}");
                assert_eq!(summary.emitted, rows.len() as u64, "{what}");
                assert_eq!(from(lowest, &rows), from(lowest, &all), "{what}");
                assert!(rows.len() < ROWS * 3 / 4, "{what}: {} rows", rows.len());
            }
            assert_eq!(backlog.used(), 0, "{what}");
        }
    }
}

async fn delete(addr: &str, row: u64) {
    let mut writer = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let write = writer.delete_documents(DeleteDocumentsRequest {
        doc_ids: vec![row],
        ..Default::default()
    });
    let written = tokio::time::timeout(ANSWERS, write).await;
    written.expect("no scan holds the shard for long").unwrap();
}

/// Every client wants every row, and only one such answer has room. The scans
/// take turns, and none is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clients_that_want_every_row_get_them_one_after_the_other() {
    let backlog = StreamBacklog::new(LIMIT);
    let (addr, _server) = serve_node(shard_of_documents(backlog.clone()).await).await;
    let clients: Vec<_> = (0..AT_ONCE)
        .map(|_| {
            let addr = addr.clone();
            tokio::spawn(async move {
                let client = Client::open(&addr, false, Keep::Everything).await;
                client.read().await
            })
        })
        .collect();
    for client in clients {
        let read = tokio::time::timeout(ANSWERS, client).await;
        let (rows, summary) = read.expect("no scan waits for one that waits").unwrap();
        assert_eq!(summary.status, QueryStatus::Success as i32);
        assert_eq!((rows.len(), summary.emitted), (ROWS, ROWS as u64));
    }
    assert_eq!(backlog.used(), 0);
}

/// The whole way through a coordinator, which reads as fast as it can. The
/// answers are those of the search that does not stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_coordinator_gets_every_answer_of_many_deep_searches_at_once() {
    const K: u32 = 1000;
    let backlog = StreamBacklog::new(LIMIT);
    let (addr, _server) = serve_node(large_shard(backlog.clone())).await;
    let coordinator =
        CoordinatorServiceImpl::new(vec![addr]).with_vector_field("vector", TEST_MODEL);
    for collapse_parents in [false, true] {
        let request = SearchRequest {
            field: "vector".into(),
            embedding_model: TEST_MODEL.into(),
            k: K,
            vector: query(),
            collapse_parents,
            ..Default::default()
        };
        let search = |streaming: bool| {
            let coordinator = coordinator.clone().with_stream_search(streaming);
            let request = Request::new(request.clone());
            tokio::spawn(async move { SearchService::search(&coordinator, request).await })
        };
        let hits = |answer: SearchResponse| -> Vec<(u64, u32)> {
            let issues = &answer.issues;
            assert_eq!(answer.status, QueryStatus::Success as i32, "{issues:?}");
            let hits = answer.hits.iter();
            hits.map(|hit| (hit.vector_id, hit.score.to_bits()))
                .collect()
        };
        let expected = hits(search(false).await.unwrap().unwrap().into_inner());
        assert_eq!(expected.len(), K as usize);
        let searches: Vec<_> = (0..AT_ONCE).map(|_| search(true)).collect();
        for search in searches {
            let answer = search.await.unwrap();
            let answer = answer.unwrap_or_else(|error| panic!("{collapse_parents}: {error}"));
            assert!(hits(answer.into_inner()) == expected, "{collapse_parents}");
        }
        assert_eq!(backlog.used(), 0);
    }
}
