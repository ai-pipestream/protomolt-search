//! A deleted row never comes back from a vector read: not from the vector
//! membership bitmap (with and without a visibility view), not from a
//! dense Query leaf or the Search route (unary and streamed), and not from
//! exact rescoring. Checked in the tail, after a flush, after a reopen,
//! after a compaction, and after a reopen of the compacted shard.
//!
//! Rows are told apart by their text, since a compaction renumbers them.
//! Each deleted row's own vector is a query, so a deleted row that came
//! back would rank first.

mod common;

use std::collections::{BTreeMap, BTreeSet};

use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, CompactShardRequest, DeleteDocumentsRequest,
    DenseExecutionMode, DocumentVisibility, ExactVectorRescoreRequest, FacetValue, FlushRequest,
    GetDocumentsRequest, QueryRequest, SearchRequest, VectorBitmapRequest,
};
use tonic::transport::Channel;
use tonic::Request;

const DIM: usize = 32;
const ROWS: usize = 96;
/// Deleted rows: the first, the last, and two inside.
const DELETED: [usize; 4] = [0, 7, 40, 95];

fn text(row: usize) -> String {
    format!("vector row {row}")
}

fn live_texts() -> BTreeSet<String> {
    (0..ROWS)
        .filter(|row| !DELETED.contains(row))
        .map(text)
        .collect()
}

fn config(dir: &std::path::Path) -> NodeConfig {
    NodeConfig {
        index_path: Some(dir.join("shard.tv")),
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        facet_fields: vec!["audience".into()],
        wal: true,
        wal_buckets: 4,
        ..pipestream_search::harness::stated_embedding(pipestream_search::harness::TEST_MODEL, DIM)
    }
}

/// Write the rows (each document public, with its vector) and delete
/// [`DELETED`].
async fn write_and_delete(client: &mut NodeServiceClient<Channel>, corpus: &[f32]) {
    let (shift, scale) = common::fit_calibration(DIM, 4, corpus);
    client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, 4, &shift, &scale,
        ))
        .await
        .unwrap();
    client
        .add_documents(tokio_stream::iter((0..ROWS).map(|row| {
            AddDocumentsRequest {
                text: text(row),
                analysis: Some(body_spec()),
                facets: vec![FacetValue {
                    field: "audience".into(),
                    value: "public".into(),
                }],
                ..Default::default()
            }
        })))
        .await
        .unwrap();
    client
        .add_vectors(tokio_stream::iter([AddVectorsRequest {
            vectors: corpus.to_vec(),
            dim: DIM as u32,
            materialized_rows: Vec::new(),
        }]))
        .await
        .unwrap();
    let deleted = client
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: DELETED.iter().map(|&row| row as u64).collect(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(deleted.deleted as usize, DELETED.len());
}

/// The text of each live document with an id in `ids`.
async fn texts_by_id(
    client: &mut NodeServiceClient<Channel>,
    ids: Vec<u64>,
) -> BTreeMap<u64, String> {
    client
        .get_documents(GetDocumentsRequest {
            doc_ids: ids,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .documents
        .into_iter()
        .map(|doc| (doc.doc_id, doc.text))
        .collect()
}

/// The texts of `ids`, failing on an id with no live document.
async fn texts_of(
    stage: &str,
    client: &mut NodeServiceClient<Channel>,
    ids: Vec<u64>,
) -> BTreeSet<String> {
    let count = ids.len();
    let texts = texts_by_id(client, ids.clone()).await;
    for id in &ids {
        assert!(
            texts.contains_key(id),
            "{stage}: id {id} has no live document"
        );
    }
    let set: BTreeSet<String> = texts.into_values().collect();
    assert_eq!(set.len(), count, "{stage}: an id came back twice");
    set
}

/// The vector membership bitmap, with and without a visibility view that
/// admits every document, sets exactly the live rows.
async fn check_bitmap(stage: &str, client: &mut NodeServiceClient<Channel>) {
    let view = DocumentVisibility {
        filter: pipestream_search::cel::compile_filter("audience == 'public'").unwrap(),
    };
    for visibility in [None, Some(view)] {
        let viewed = visibility.is_some();
        let bitmap = client
            .resolve_vector_bitmap(VectorBitmapRequest {
                field: "vector".into(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                visibility,
            })
            .await
            .unwrap()
            .into_inner();
        let set: Vec<u64> = (0..bitmap.label_count)
            .filter(|&pos| bitmap.bits[(pos / 8) as usize] & (1 << (pos % 8)) != 0)
            .map(|pos| bitmap.base_label + pos)
            .collect();
        let label = format!("{stage} bitmap (view {viewed})");
        assert_eq!(texts_of(&label, client, set).await, live_texts(), "{label}");
    }
}

/// For each deleted row's vector, every dense read answers the live rows
/// only: a Query leaf and the Search route, unary and streamed, at a k
/// past the shard's size, and an exact rescore over every id.
async fn check_dense_reads(
    stage: &str,
    addr: &str,
    client: &mut NodeServiceClient<Channel>,
    corpus: &[f32],
) {
    for &row in &DELETED {
        let vector = corpus[row * DIM..(row + 1) * DIM].to_vec();
        for stream in [false, true] {
            let coordinator =
                CoordinatorServiceImpl::new(vec![addr.to_string()]).with_stream_search(stream);
            let query = SearchService::query(
                &coordinator,
                Request::new(QueryRequest {
                    k: ROWS as u32 * 2,
                    selection_k: ROWS as u32 * 2,
                    selection: Some(common::dense_selection(
                        "dense",
                        vector.clone(),
                        DenseExecutionMode::Exhaustive as i32,
                        0,
                    )),
                    ..Default::default()
                }),
            )
            .await
            .unwrap()
            .into_inner();
            let label = format!("{stage} query (row {row}, stream {stream})");
            let ids = query.hits.iter().map(|hit| hit.doc_id).collect();
            assert_eq!(texts_of(&label, client, ids).await, live_texts(), "{label}");
            let search = SearchService::search(
                &coordinator,
                Request::new(SearchRequest {
                    field: "vector".into(),
                    embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                    k: ROWS as u32 * 2,
                    vector: vector.clone(),
                    ..Default::default()
                }),
            )
            .await
            .unwrap()
            .into_inner();
            let label = format!("{stage} search (row {row}, stream {stream})");
            let ids = search.hits.iter().map(|hit| hit.vector_id).collect();
            assert_eq!(texts_of(&label, client, ids).await, live_texts(), "{label}");
        }
        let rescored = client
            .exact_vector_rescore(ExactVectorRescoreRequest {
                field: "vector".into(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                vector,
                candidate_ids: (0..ROWS as u64 * 2).collect(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let label = format!("{stage} exact rescore (row {row})");
        let ids = rescored.hits.iter().map(|hit| hit.doc_id).collect();
        assert_eq!(texts_of(&label, client, ids).await, live_texts(), "{label}");
    }
}

async fn check_stage(stage: &str, addr: &str, corpus: &[f32]) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    check_bitmap(stage, &mut client).await;
    check_dense_reads(stage, addr, &mut client, corpus).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deleted_rows_never_come_back_from_a_vector_read() {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("deleted-vector-rows-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let corpus = common::unit_vectors(ROWS, DIM, 0xDE1E_7E00);

    let (addr, handle) = common::start_empty_node(config(&dir)).await;
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    write_and_delete(&mut client, &corpus).await;
    check_stage("tail", &addr, &corpus).await;
    client.flush(FlushRequest {}).await.unwrap();
    check_stage("flushed", &addr, &corpus).await;
    drop(client);
    handle.abort();
    let _ = handle.await;

    let (addr, handle) = common::start_opened_node(config(&dir)).await;
    check_stage("reopened", &addr, &corpus).await;
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    let compacted = client
        .compact_shard(CompactShardRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(compacted.tombstones_reclaimed as usize, DELETED.len());
    check_stage("compacted", &addr, &corpus).await;
    drop(client);
    handle.abort();
    let _ = handle.await;

    let (addr, handle) = common::start_opened_node(config(&dir)).await;
    check_stage("compacted and reopened", &addr, &corpus).await;
    handle.abort();
    let _ = std::fs::remove_dir_all(dir);
}
