//! What a shard of these tests holds, how it gets there, and what it
//! answers.

use pipestream_search::analyzer::body_spec;
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::node_agent::rows_of;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, Bm25SearchRequest, FacetValue, FlushRequest,
    HealthRequest, HealthResponse, SearchRequest,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Request;

use crate::common::{unit_vectors, DIM};
use crate::ingest::ingest;

const WORDS: [&str; 8] = [
    "court", "appeal", "claim", "denied", "brief", "steps", "reporter", "motion",
];
const COURTS: [&str; 4] = ["scotus", "ca9", "ca5", "nysd"];

fn doc_text(i: usize) -> String {
    (0..(3 + i % 5))
        .map(|j| WORDS[(i * 7 + j * 3) % WORDS.len()])
        .collect::<Vec<_>>()
        .join(" ")
}

pub(crate) async fn client(addr: &str) -> NodeServiceClient<tonic::transport::Channel> {
    NodeServiceClient::connect(addr.to_string()).await.unwrap()
}

/// Documents `from..to` with a court facet, then the matching vectors.
pub(crate) async fn ingest_range(addr: &str, from: usize, to: usize) {
    ingest_documents(addr, from, to).await;
    let mut c = client(addr).await;
    let corpus = unit_vectors(to, DIM, 0x5EED_CA11);
    let (tx, rx) = mpsc::channel(8);
    tokio::spawn(async move {
        let _ = tx
            .send(AddVectorsRequest::vectors_only(
                corpus[from * DIM..to * DIM].to_vec(),
                DIM as u32,
                pipestream_search::harness::TEST_MODEL,
            ))
            .await;
    });
    let added = c
        .add_vectors(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner()
        .added;
    assert_eq!(added as usize, to - from);
}

pub(crate) async fn ingest_documents(addr: &str, from: usize, to: usize) {
    let docs = (from..to)
        .map(|i| AddDocumentsRequest {
            text: doc_text(i),
            analysis: Some(body_spec()),
            facets: vec![FacetValue {
                field: "court".into(),
                value: COURTS[i % COURTS.len()].into(),
            }],
            ..Default::default()
        })
        .collect();
    let added = ingest(addr, docs).await.unwrap().added;
    assert_eq!(added as usize, to - from);
}

pub(crate) async fn flush(addr: &str) {
    client(addr).await.flush(FlushRequest {}).await.unwrap();
}

pub(crate) async fn health(addr: &str) -> HealthResponse {
    client(addr)
        .await
        .health(HealthRequest {})
        .await
        .unwrap()
        .into_inner()
}

pub(crate) fn counts(h: &HealthResponse) -> (u64, u64, u64, u64) {
    (rows_of(h), h.bm25_docs, h.live_docs, h.deleted_docs)
}

/// The answers the coordinator gives that must not depend on which copy served them.
pub(crate) async fn signature(c: &CoordinatorServiceImpl) -> Vec<String> {
    let base = |text: &str| Bm25SearchRequest {
        text: text.to_string(),
        k: 30,
        analysis: Some(body_spec()),
        ..Default::default()
    };
    let mut out = Vec::new();
    for probe in [
        base("court"),
        base("court appeal"),
        Bm25SearchRequest {
            facet_fields: vec!["court".into()],
            ..base("claim denied")
        },
        Bm25SearchRequest {
            filter: "court == \"ca9\"".into(),
            ..base("court")
        },
    ] {
        let resp = SearchService::bm25_search(c, Request::new(probe))
            .await
            .unwrap()
            .into_inner();
        assert!(!resp.hits.is_empty());
        out.push(format!(
            "{:?}",
            (
                resp.hits
                    .iter()
                    .map(|h| (h.doc_id, h.score.to_bits()))
                    .collect::<Vec<_>>(),
                resp.kth_best.to_bits(),
                resp.facets,
            )
        ));
    }
    let queries = unit_vectors(3, DIM, 0x0E0E_0001);
    for q in 0..3 {
        let resp = SearchService::search(
            c,
            Request::new(SearchRequest {
                field: "vector".into(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                k: 10,
                vector: queries[q * DIM..(q + 1) * DIM].to_vec(),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(resp.hits.len(), 10);
        out.push(format!(
            "{:?}",
            resp.hits
                .iter()
                .map(|h| (h.vector_id, h.score.to_bits()))
                .collect::<Vec<_>>()
        ));
    }
    out
}
