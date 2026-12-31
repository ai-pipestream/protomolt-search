//! `Search` runs its vector scan over one of two routes: each shard's one
//! answer, or its stream of rows. A request gets the same response from
//! both, whatever it asks for: the same rows with the same scores, parents,
//! identities and rerank texts, the same counts, and the same refusals.

mod common;
#[path = "common/dir.rs"]
mod dir;
#[path = "common/ingest.rs"]
mod ingest;

use std::path::PathBuf;

use common::faulty_node::{serve_faulty, Faults};
use common::{fit_calibration, unit_vectors};
use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::coordinator::{CoordinatorServiceImpl, ResultMemory};
use pipestream_search::harness::{self, TEST_MODEL};
use pipestream_search::node::{Bm25Shard, NodeConfig, NodeServiceImpl};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, DenseFilterStrategy, DocLineage, DocumentIdentity,
    FloorPruneMode, FlushRequest, IntegerValue, QueryStatus, SearchRequest, SearchResponse,
};
use pipestream_search::postings::{AnalyzedDoc, Bm25Store};
use pipestream_search::vector::{VectorIndex, EMBEDDED_TURBOVEC};
use tonic::{Request, Status};

const DIM: usize = 16;
const SHARDS: usize = 3;
const PER_SHARD: usize = 24;
/// The seal bound: rows come in year order, so each sealed file is one year.
const PER_YEAR: usize = 8;
/// Fewer than the rows, so that every parent has several, on several shards.
const PARENTS: u64 = 17;

/// Row `row` of the corpus. Every fifth has no imported identity.
fn document(row: usize) -> AddDocumentsRequest {
    let parent = row as u64 % PARENTS + 1;
    let text = format!("passage {row} of parent {parent}");
    AddDocumentsRequest {
        original_source: Some(common::protobuf_source(&text, "key")),
        text,
        analysis: Some(body_spec()),
        integers: vec![IntegerValue {
            field: "year".into(),
            value: 2000 + (row % PER_SHARD / PER_YEAR) as i64,
        }],
        lineage: Some(DocLineage {
            parent_id: parent,
            group_id: parent,
            span_start: 0,
            span_end: 7,
        }),
        identity: (!row.is_multiple_of(5)).then(|| DocumentIdentity {
            document_key: format!("doc-{row}").into_bytes(),
            version: 3,
            chunk_ordinal: None,
        }),
        ..Default::default()
    }
}

type Server = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

/// The corpus on [`SHARDS`] shards of sealed files.
struct Fleet {
    addrs: Vec<String>,
    servers: Vec<Server>,
    vectors: Vec<f32>,
    /// Which calls each shard answers.
    faults: [Faults; SHARDS],
    /// Removed when the fleet is dropped.
    _dir: dir::TestDir,
}

async fn load(addr: &str, shard: usize, vectors: &[f32], calibration: &(Vec<f32>, Vec<f32>)) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let backend = harness::embedded_backend_request(DIM, 4, &calibration.0, &calibration.1);
    client.configure_vector_backend(backend).await.unwrap();
    let first = shard * PER_SHARD;
    for start in (first..first + PER_SHARD).step_by(PER_YEAR) {
        let rows = start..start + PER_YEAR;
        ingest::ingest(addr, rows.clone().map(document).collect())
            .await
            .unwrap();
        let batch = vectors[rows.start * DIM..rows.end * DIM].to_vec();
        let batch = AddVectorsRequest::vectors_only(batch, DIM as u32, TEST_MODEL);
        pipestream_search::harness::add_vectors(&client, tokio_stream::iter([batch]))
            .await
            .unwrap();
    }
    client.flush(FlushRequest {}).await.unwrap();
}

impl Fleet {
    async fn start(tag: &str) -> Self {
        let dir = dir::tempdir(tag);
        let vectors = unit_vectors(SHARDS * PER_SHARD, DIM, 0x2079_0001);
        let calibration = fit_calibration(DIM, 4, &vectors);
        let faults: [Faults; SHARDS] = Default::default();
        let (mut addrs, mut servers) = (Vec::new(), Vec::new());
        for (shard, faults) in faults.iter().enumerate() {
            let index_path: PathBuf = dir.join(format!("shard-{shard}.tv"));
            let config = NodeConfig {
                vector_embedding: harness::test_embedding(DIM),
                index_path: Some(index_path),
                analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
                integer_fields: vec!["year".into()],
                seal_tail_docs: PER_YEAR as u32,
                slot_offset: (shard * PER_SHARD) as u64,
                wal: false,
                ..Default::default()
            };
            let node = NodeServiceImpl::new(None, config);
            let (addr, server) = serve_faulty(node, faults.clone()).await;
            load(&addr, shard, &vectors, &calibration).await;
            addrs.push(addr);
            servers.push(server);
        }
        Self {
            addrs,
            servers,
            vectors,
            faults,
            _dir: dir,
        }
    }

    fn stop(self) {
        self.servers.iter().for_each(Server::abort);
    }
}

fn request(vector: &[f32], k: u32) -> SearchRequest {
    SearchRequest {
        request_id: "routes".into(),
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        k,
        vector: vector.to_vec(),
        include_shard_stats: true,
        ..Default::default()
    }
}

/// One change to a request, by name.
type Change = (&'static str, fn(&mut SearchRequest));

/// Every option of a `Search`, valid and not.
const OPTIONS: &[Change] = &[
    ("plain", |_| {}),
    ("k past the corpus", |r| r.k = 500),
    ("k unset", |r| r.k = 0),
    ("k past max_k", |r| r.k = 1_000_000),
    ("filter", |r| r.filter = "year == 2001".into()),
    ("filter with no match", |r| r.filter = "year == 1066".into()),
    ("unknown column", |r| r.filter = "height == 3".into()),
    ("not a filter", |r| r.filter = "year ==".into()),
    ("enumerate_all", |r| r.enumerate_all = true),
    ("enumerate_max_rows", |r| r.enumerate_max_rows = Some(5)),
    ("filter for speed", |r| {
        r.filter = "year >= 2001".into();
        r.filter_strategy = DenseFilterStrategy::Speed as i32;
    }),
    ("enumerate small", |r| {
        r.filter = "year >= 2001".into();
        r.filter_strategy = DenseFilterStrategy::EnumerateSmall as i32;
    }),
    ("unknown strategy", |r| r.filter_strategy = 99),
    ("staged_selection", |r| r.staged_selection = true),
    ("patience", |r| {
        r.patience_saturation_ppm = Some(900_000);
        r.patience_hops = Some(4);
    }),
    ("floor_prune", |r| r.floor_prune = Some(true)),
    ("floor_prune off", |r| r.floor_prune = Some(false)),
    ("floor controls", |r| {
        r.floor_prune = Some(true);
        r.floor_greediness_ppm = Some(100_000);
        r.floor_clamp_min = Some(3);
    }),
    ("seeded cap", |r| {
        r.floor_prune = Some(true);
        r.floor_prune_mode = FloorPruneMode::SeededCap as i32;
    }),
    ("unknown prune mode", |r| r.floor_prune_mode = 99),
    ("no partial answer", |r| {
        r.allow_partial_results = Some(false)
    }),
    ("timeouts", |r| {
        r.shard_timeout_ms = Some(60_000);
        r.query_timeout_ms = Some(60_000);
    }),
    ("bad timeout", |r| r.shard_timeout_ms = Some(0)),
    ("no shard stats", |r| r.include_shard_stats = false),
    ("wrong dimension", |r| r.vector.truncate(8)),
    ("no vector", |r| r.vector.clear()),
    ("not a number", |r| r.vector[3] = f32::NAN),
    ("wrong field", |r| r.field = "other".into()),
    ("wrong model", |r| r.embedding_model = "other@1".into()),
];

async fn search(
    coordinator: &CoordinatorServiceImpl,
    request: SearchRequest,
) -> Result<SearchResponse, Status> {
    let answer = coordinator.search(Request::new(request)).await;
    answer.map(tonic::Response::into_inner)
}

/// What a stream adds to the answer of a collapse: per hit, its parent's
/// chunks, of which the hit is the first.
fn check_groups(response: &SearchResponse) {
    assert_eq!(response.groups.len(), response.hits.len());
    for (hit, group) in response.hits.iter().zip(&response.groups) {
        assert_eq!(group.parent_id, hit.parent_id);
        let first = &group.chunks[0];
        assert_eq!((first.vector_id, first.score), (hit.vector_id, hit.score));
        assert_eq!(first.identity, hit.identity);
        for chunk in &group.chunks {
            assert!(chunk.score >= response.chunk_floor);
        }
    }
}

/// `response` without what the two routes may differ in: the chunk groups,
/// the rows a shard sent, which a stream sends before it knows the last of
/// them, and the time it took.
fn comparable(mut response: SearchResponse) -> SearchResponse {
    response.groups.clear();
    response.chunk_floor = 0.0;
    for stats in &mut response.shard_stats {
        stats.rows_received = 0;
        stats.elapsed_ms = 0.0;
    }
    response
}

/// Ask both routes for `request`; they answer alike, or refuse alike.
async fn agree(
    streaming: &CoordinatorServiceImpl,
    request: SearchRequest,
    asked: &str,
) -> Option<SearchResponse> {
    let one_answer = streaming.clone().with_stream_search(false);
    let collapse = request.collapse_parents;
    let expected = search(&one_answer, request.clone()).await;
    let streamed = search(streaming, request).await;
    match (expected, streamed) {
        (Ok(expected), Ok(streamed)) => {
            if collapse {
                check_groups(&streamed);
            }
            let streamed = comparable(streamed);
            assert_eq!(streamed, comparable(expected), "{asked}");
            Some(streamed)
        }
        (Err(expected), Err(streamed)) => {
            // The first of the shards to refuse is the one the text names.
            assert_eq!(streamed.code(), expected.code(), "{asked}: {streamed}");
            None
        }
        (expected, streamed) => panic!("{asked}: {expected:?} but streamed {streamed:?}"),
    }
}

/// Every option alone, and with parents collapsed, texts asked for, and both.
async fn compare_every_option(coordinator: &CoordinatorServiceImpl, vectors: &[f32]) {
    let mut answered = 0;
    for (name, option) in OPTIONS {
        for (collapse, texts) in [(false, false), (false, true), (true, false), (true, true)] {
            let mut asked = request(&vectors[..DIM], 10);
            asked.collapse_parents = collapse;
            asked.include_rerank_candidate = texts;
            option(&mut asked);
            let case = format!("{name}, collapse={collapse}, texts={texts}");
            let Some(response) = agree(coordinator, asked, &case).await else {
                continue;
            };
            answered += 1;
            assert!(response.segments_total > 0, "{case}");
            for hit in &response.hits {
                let row = document(hit.vector_id as usize);
                assert_eq!(hit.identity, row.identity, "{case}");
                let parent = row.lineage.unwrap().parent_id;
                assert_eq!(hit.parent_id, if collapse { parent } else { 0 }, "{case}");
                let text = hit.rerank_candidate.as_ref().map(|held| held.text.as_str());
                assert_eq!(text, texts.then_some(row.text.as_str()), "{case}");
            }
        }
    }
    assert!(answered >= 36, "only {answered} requests were answered");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_routes_answer_every_option_alike() {
    let fleet = Fleet::start("search-routes").await;
    let flat = CoordinatorServiceImpl::new(fleet.addrs.clone());
    compare_every_option(&flat, &fleet.vectors).await;
    let filtered = SearchRequest {
        filter: "year == 2001".into(),
        ..request(&fleet.vectors[..DIM], 10)
    };
    let skipped = agree(&flat, filtered, "one year").await.unwrap();
    // One file of each shard holds the year.
    assert_eq!((skipped.segments_total, skipped.segments_skipped), (9, 6));
    fleet.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_routes_answer_every_option_alike_below_a_relay() {
    let fleet = Fleet::start("search-routes-relay").await;
    let (relay, _, server) = harness::start_relay(fleet.addrs[..2].to_vec()).await;
    let over = CoordinatorServiceImpl::new(vec![relay, fleet.addrs[2].clone()]);
    compare_every_option(&over, &fleet.vectors).await;
    server.abort();
    fleet.stop();
}

/// Below the relay one shard is away and the other breaks off after its first
/// rows: the relay has rows, and no finished scan that could say which columns
/// there are. A filter on a column both shards have is not misspelled for
/// that. The caller gets the rows there are, as without the relay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_filter_is_not_called_misspelled_when_no_scan_below_a_relay_finished() {
    let fleet = Fleet::start("search-routes-broken-relay").await;
    let below = CoordinatorServiceImpl::new(fleet.addrs[..2].to_vec());
    let flat = below.clone();
    let (relay, _, server) = harness::start_relay_over(below).await;
    let over = CoordinatorServiceImpl::new(vec![relay]);
    let away = tonic::Code::Unavailable;
    for collapse_parents in [false, true] {
        let asked = SearchRequest {
            filter: "year >= 2000".into(),
            allow_partial_results: Some(true),
            collapse_parents,
            ..request(&fleet.vectors[..DIM], 10)
        };
        let mut answers = Vec::new();
        for coordinator in [&flat, &over] {
            fleet.faults[0].refuse("StreamSearch", away);
            fleet.faults[1].fail_after_rows(away);
            answers.push(search(coordinator, asked.clone()).await);
            fleet.faults[0].heal();
            fleet.faults[1].heal();
        }
        let through_relay = answers.pop().unwrap().unwrap();
        let without = answers.pop().unwrap().unwrap();
        assert!(!without.hits.is_empty());
        assert_eq!(through_relay.hits, without.hits);
        assert_eq!(through_relay.coverage, without.coverage);
        assert_eq!(through_relay.status, QueryStatus::Warn as i32);
    }
    server.abort();
    fleet.stop();
}

/// A node with one row per text of `bytes` bytes.
async fn texts_node(rows: usize, bytes: usize) -> (String, Server, Vec<f32>) {
    let vectors = unit_vectors(rows, 64, 0x2079_0002);
    let mut index = VectorIndex::create(EMBEDDED_TURBOVEC, 64, 4).unwrap();
    index.add(&vectors, 64).unwrap();
    index.prepare().unwrap();
    let mut store = Bm25Store::new();
    for row in 0..rows {
        let text = "x".repeat(bytes);
        let terms = AnalyzedDoc::body(vec![("x".into(), 1, vec![(0, 1)])], 1);
        store.add_document(row as u32, text, terms);
    }
    let config = NodeConfig {
        vector_embedding: harness::test_embedding(64),
        ..Default::default()
    };
    let node =
        NodeServiceImpl::new(Some(index), config).with_bm25(Some(Bm25Shard::Building(store)));
    let (addr, server) = harness::serve_node(node).await;
    (addr, server, vectors)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn texts_of_more_than_64_mib_come_back_over_both_routes() {
    let (rows, bytes) = (10, 7 << 20);
    let (addr, server, vectors) = texts_node(rows, bytes).await;
    let coordinator = CoordinatorServiceImpl::new(vec![addr]);
    for collapse_parents in [false, true] {
        let asked = SearchRequest {
            collapse_parents,
            include_rerank_candidate: true,
            ..request(&vectors[..64], rows as u32)
        };
        let case = format!("collapse={collapse_parents}");
        let answer = agree(&coordinator, asked, &case).await.unwrap();
        assert_eq!(answer.hits.len(), rows);
        let texts = answer.hits.iter().map(|hit| &hit.rerank_candidate);
        assert!(texts.flatten().all(|held| held.text.len() == bytes));
    }
    server.abort();
}

/// The texts a shard sends after its scan count against the limit too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn texts_past_the_memory_of_the_coordinator_are_refused_by_name() {
    let (rows, bytes) = (10, 1 << 20);
    let (addr, server, vectors) = texts_node(rows, bytes).await;
    for collapse_parents in [false, true] {
        let asked = SearchRequest {
            collapse_parents,
            include_rerank_candidate: true,
            ..request(&vectors[..64], rows as u32)
        };
        for (mib, answered) in [(8, false), (10, true)] {
            let memory = ResultMemory::new(mib << 20);
            let coordinator =
                CoordinatorServiceImpl::new(vec![addr.clone()]).with_result_memory(memory.clone());
            let answer = search(&coordinator, asked.clone()).await;
            let case = format!("collapse={collapse_parents} {mib} MiB");
            assert_eq!(answer.is_ok(), answered, "{case}");
            if let Err(refused) = answer {
                assert_eq!(refused.code(), tonic::Code::ResourceExhausted, "{case}");
                assert!(refused.message().contains("--result-memory-mib"), "{case}");
            }
            assert_eq!(memory.used(), 0, "{case}");
        }
    }
    server.abort();
}

/// The caller of a relay has a limit under the same flag, so the refusal says
/// whose is too small.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_without_the_memory_for_the_texts_is_refused_by_its_address() {
    let (rows, bytes) = (10, 1 << 20);
    let (addr, server, vectors) = texts_node(rows, bytes).await;
    let memory = ResultMemory::new(4 << 20);
    let below = CoordinatorServiceImpl::new(vec![addr]).with_result_memory(memory.clone());
    let (relay, _, relay_server) = harness::start_relay_over(below).await;
    let over = CoordinatorServiceImpl::new(vec![relay.clone()]);
    let asked = SearchRequest {
        include_rerank_candidate: true,
        ..request(&vectors[..64], rows as u32)
    };
    let refused = search(&over, asked).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::ResourceExhausted);
    let named = format!("node {relay}: the relay has no memory for ");
    assert!(refused.message().contains(&named), "{refused}");
    assert!(refused.message().contains("--result-memory-mib"));
    assert_eq!(memory.used(), 0);
    relay_server.abort();
    server.abort();
}
