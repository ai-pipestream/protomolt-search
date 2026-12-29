//! Document mode (`CollapseSpec.document`): k documents, each with every
//! admitted chunk, checked against an uncollapsed query over every row.

mod common;

use std::collections::HashMap;

use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    search_query, selection_query, AddDocumentsRequest, CollapseSpec, DocLineage,
    DocumentChunkOrder, DocumentMode, IntegerValue, LexicalQuery, QueryGroup, QueryHit,
    QueryRequest, QueryResponse, SearchQuery, SelectionQuery,
};
use tonic::{Code, Request};

use common::{fit_calibration, mock::start_mock_analysis, unit_vectors};

#[path = "common/cluster.rs"]
mod cluster;
use cluster::{start_shard, ShardGuard, ShardSpec};

#[path = "document_mode/hnsw.rs"]
mod hnsw;
#[path = "document_mode/hybrid.rs"]
mod hybrid;
#[path = "document_mode/refusals.rs"]
mod refusals;
#[path = "document_mode/relay.rs"]
mod relay;
#[path = "document_mode/relay_loss.rs"]
mod relay_loss;
#[path = "document_mode/scenarios.rs"]
mod scenarios;
#[path = "document_mode/shard_loss.rs"]
mod shard_loss;
#[path = "document_mode/stream.rs"]
mod stream;

pub(crate) const DIM: usize = 32;
pub(crate) const SHARDS: usize = 3;
pub(crate) const SHARD_ROWS: usize = 12;
pub(crate) const ROWS: usize = SHARDS * SHARD_ROWS;

/// Row `row`'s parent: rows 0 and 1 have no lineage; the rest belong to
/// eight documents of different lengths, dealt so that most documents
/// have chunks on every shard.
pub(crate) fn parent_of(row: usize) -> Option<u64> {
    (row >= 2).then(|| 100 + ((row * 7) % 8) as u64)
}

/// The chunk's span start: its rank among its document's rows, reversed,
/// so reading order differs from doc id order.
pub(crate) fn span_of(row: usize) -> u32 {
    ((ROWS - row) * 10) as u32
}

fn document(row: usize) -> AddDocumentsRequest {
    let zebras = row % 5;
    let text = if zebras == 0 {
        format!("plain chunk {row}")
    } else {
        format!("{} chunk {row}", vec!["zebra"; zebras].join(" "))
    };
    AddDocumentsRequest {
        text,
        integers: vec![IntegerValue {
            field: "year".into(),
            value: row as i64,
        }],
        lineage: parent_of(row).map(|parent_id| DocLineage {
            parent_id,
            group_id: 0,
            span_start: span_of(row),
            span_end: span_of(row) + 5,
        }),
        ..Default::default()
    }
}

pub(crate) struct Fleet {
    pub(crate) coordinator: CoordinatorServiceImpl,
    pub(crate) qvec: Vec<f32>,
    pub(crate) addrs: Vec<String>,
    pub(crate) analysis: String,
    _handles: Vec<ShardGuard>,
}

pub(crate) async fn start_fleet() -> Fleet {
    let corpus = unit_vectors(ROWS, DIM, 0xD0C5);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let (analysis, mock) = start_mock_analysis().await;
    let mut handles = vec![ShardGuard::from(mock)];
    let mut addrs = Vec::new();
    for shard in 0..SHARDS {
        let start = shard * SHARD_ROWS;
        let (addr, handle) = start_shard(ShardSpec {
            config: NodeConfig {
                vector_embedding: pipestream_search::harness::test_embedding(DIM),
                slot_offset: start as u64,
                analysis_addr: Some(analysis.clone()),
                integer_fields: vec!["year".into()],
                ..Default::default()
            },
            backend: Some(pipestream_search::harness::embedded_backend_request(
                DIM, 4, &shift, &scale,
            )),
            docs: (start..start + SHARD_ROWS).map(document).collect(),
            vectors: corpus[start * DIM..(start + SHARD_ROWS) * DIM].to_vec(),
            dim: DIM as u32,
        })
        .await;
        addrs.push(addr);
        handles.push(handle);
    }
    let coordinator = CoordinatorServiceImpl::new(addrs.clone())
        .with_bm25(Some(analysis.clone()), Default::default());
    Fleet {
        coordinator,
        qvec: corpus[5 * DIM..6 * DIM].to_vec(),
        addrs,
        analysis,
        _handles: handles,
    }
}

pub(crate) fn dense_leaf(vector: &[f32]) -> SelectionQuery {
    common::dense_selection(
        "d",
        vector.to_vec(),
        pipestream_search::pb::DenseExecutionMode::Exhaustive as i32,
        0,
    )
}

pub(crate) fn lexical_leaf(text: &str) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: "t".into(),
            query: Some(search_query::Query::Lexical(LexicalQuery {
                text: text.into(),
                ..Default::default()
            })),
        })),
    }
}

pub(crate) fn parent_collapse() -> Option<CollapseSpec> {
    Some(CollapseSpec {
        column: "parent_id".into(),
        map_key: None,
        inner_hits: 0,
    })
}

pub(crate) fn document_mode(max_chunks: u32, order: DocumentChunkOrder) -> Option<DocumentMode> {
    Some(DocumentMode {
        max_chunks_per_document: max_chunks,
        chunk_order: order as i32,
    })
}

pub(crate) async fn query(
    coordinator: &CoordinatorServiceImpl,
    req: QueryRequest,
) -> Result<QueryResponse, tonic::Status> {
    coordinator
        .query(Request::new(req))
        .await
        .map(|r| r.into_inner())
}

/// Every row's score under `selection`, from one uncollapsed query that
/// returns every row the selection admits.
pub(crate) async fn every_score(fleet: &Fleet, selection: SelectionQuery) -> Vec<QueryHit> {
    query(
        &fleet.coordinator,
        QueryRequest {
            k: ROWS as u32,
            selection: Some(selection),
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .hits
}

/// The parent key a group is keyed by (a row without lineage is its own
/// parent in the high-bit domain).
pub(crate) fn key_of(row: usize) -> u64 {
    parent_of(row).unwrap_or((1 << 63) | row as u64)
}

/// The oracle's documents in rank order: by first appearance in the
/// uncollapsed order, each with every row of the document.
pub(crate) fn oracle(
    order: &[QueryHit],
    admitted: impl Fn(usize) -> bool,
) -> Vec<(u64, Vec<usize>)> {
    let mut documents: Vec<(u64, Vec<usize>)> = Vec::new();
    for hit in order {
        let key = key_of(hit.doc_id as usize);
        if documents.iter().all(|(k, _)| *k != key) {
            let rows = (0..ROWS)
                .filter(|&r| key_of(r) == key && admitted(r))
                .collect();
            documents.push((key, rows));
        }
    }
    documents
}

pub(crate) fn group_key(group: &QueryGroup) -> u64 {
    match group.key.as_ref().and_then(|k| k.value.as_ref()) {
        Some(pipestream_search::pb::sort_value::Value::UnsignedInteger(key)) => *key,
        other => panic!("not a parent key: {other:?}"),
    }
}

pub(crate) fn scores_by_row(hits: &[QueryHit]) -> HashMap<u64, f32> {
    hits.iter().map(|h| (h.doc_id, h.score)).collect()
}

pub(crate) fn expect_refusal(
    result: Result<QueryResponse, tonic::Status>,
    code: Code,
    needle: &str,
) {
    let status = result.unwrap_err();
    assert_eq!(status.code(), code, "{status:?}");
    assert!(
        status.message().contains(needle),
        "{needle:?} not in {status:?}"
    );
}
