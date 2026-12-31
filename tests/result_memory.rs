//! The memory that large streamed answers may take (`ResultMemory`): an
//! embedded engine keeps to the limit it was given, and the metrics show it.
//! The metrics add up the limits of a process, so this is a program's only
//! test.

mod common;

use pipestream_search::analyzer::body_spec;
use pipestream_search::embedded::{EmbeddedSearch, EmbeddedSearchConfig, EmbeddedShardConfig};
use pipestream_search::harness::{self, TEST_MODEL};
use pipestream_search::metrics;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{AddDocumentsRequest, AddVectorsRequest, SearchRequest};
use tonic::{Code, Request, Status};

const DIM: usize = 32;
const ROWS: usize = 6;
/// Four of the texts pass the MiB that no search has to share.
const TEXT_BYTES: usize = 300 << 10;
const LIMIT: u64 = 12_345;

/// An engine with [`ROWS`] long texts and `limit` bytes for large answers.
async fn engine(limit: u64, vectors: &[f32]) -> EmbeddedSearch {
    let shard = EmbeddedShardConfig::in_memory(0)
        .with_vector_embedding(harness::embedding(TEST_MODEL, DIM));
    let config = EmbeddedSearchConfig {
        result_memory_bytes: limit,
        ..EmbeddedSearchConfig::single(shard)
    };
    let engine = EmbeddedSearch::open(config).await.unwrap();
    let (shift, scale) = harness::fit_calibration(DIM, 4, vectors);
    let backend = harness::embedded_broadcast_request(DIM, 4, &shift, &scale, String::new());
    engine.broadcast_vector_backend(backend).await.unwrap();
    let document = AddDocumentsRequest {
        text: format!("zebra{}", " ".repeat(TEXT_BYTES)),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    let documents = vec![document; ROWS];
    let documents = engine.add_documents(0, documents).await.unwrap();
    let vectors = AddVectorsRequest::vectors_only(vectors.to_vec(), DIM as u32, TEST_MODEL);
    let vectors = vectors.beside(documents.first_row);
    engine.add_vectors(0, vec![vectors]).await.unwrap();
    engine
}

/// How many of the best `k` rows come back with their text.
async fn texts(engine: &EmbeddedSearch, vectors: &[f32], k: usize) -> Result<usize, Status> {
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        vector: vectors[..DIM].to_vec(),
        k: k as u32,
        include_rerank_candidate: true,
        ..Default::default()
    };
    let answer = engine
        .search_service()
        .search(Request::new(request))
        .await?;
    let hits = answer.into_inner().hits.into_iter();
    let texts = hits.filter_map(|hit| hit.rerank_candidate);
    Ok(texts.filter(|held| held.text.len() > TEXT_BYTES).count())
}

/// The limit, the bytes in use and the refusals: as the metrics page has
/// them, which has to be what the snapshot has.
fn shown() -> [u64; 3] {
    let page = metrics::render(&[]);
    let snapshot = metrics::snapshot("test", &[]);
    ["limit_bytes", "used_bytes", "refused_total"].map(|series| {
        let name = format!("turbovec_result_memory_{series}");
        let mut lines = page.lines().filter_map(|line| line.strip_prefix(&name));
        let value: u64 = lines.next().unwrap().trim().parse().unwrap();
        let mut samples = snapshot.samples.iter();
        let sample = samples.find(|sample| sample.name == name).unwrap();
        assert_eq!(sample.value, value as f64, "{name}");
        value
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_embedded_engine_keeps_to_its_limit_and_the_metrics_show_it() {
    let vectors = harness::unit_vectors(ROWS, DIM, 0x2079_0003);
    let small = engine(LIMIT, &vectors).await;
    assert_eq!(shown(), [LIMIT, 0, 0]);
    assert_eq!(texts(&small, &vectors, 1).await.unwrap(), 1);
    let refused = texts(&small, &vectors, ROWS).await.unwrap_err();
    assert_eq!(refused.code(), Code::ResourceExhausted);
    let named = "result_memory_bytes of an embedded engine";
    assert!(refused.message().contains(named), "{refused}");
    assert_eq!(shown(), [LIMIT, 0, 1]);
    drop(small);

    let large = engine(64 << 20, &vectors).await;
    assert_eq!(texts(&large, &vectors, ROWS).await.unwrap(), ROWS);
}
