//! Generation-overlay mutation acceptance: one tombstone decision is shared
//! by lexical, vector, exact-rerank, browse, fetch, and replacement paths.

mod common;

use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    search_query, selection_query, AddDocumentsRequest, AddVectorsRequest, Bm25SearchRequest,
    BrowseShardRequest, CommitReplacementsRequest, DeleteDocumentsRequest, DenseQuery,
    ExactVectorRescoreRequest, FetchValuesRequest, FlushRequest, GetDocumentsRequest,
    HealthRequest, QueryRequest, Replacement, SearchQuery, SelectionQuery, TermStatsRequest,
};
use tonic::Request;

const DIM: usize = 64;

/// Rows of the descending-deletes test.
const ROWS: usize = 131;

/// Every read path of the node at `addr` hides rows 0, 1, 64 and 129 and
/// shows the other 127.
async fn assert_visible(addr: &str, vector: &[f32]) {
    let expected = (0..ROWS as u64)
        .filter(|id| ![0, 1, 64, 129].contains(id))
        .collect::<Vec<_>>();
    let mut node = NodeServiceClient::connect(addr.to_owned()).await.unwrap();
    let health = node.health(HealthRequest {}).await.unwrap().into_inner();
    assert_eq!((health.live_docs, health.deleted_docs), (127, 4));
    let stats = node
        .term_stats(TermStatsRequest {
            version_only: false,
            visibility: None,
            terms: vec!["common".into()],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(stats.doc_count, 127);
    assert_eq!(stats.doc_frequencies, vec![127]);
    let browse = node
        .browse_shard(BrowseShardRequest {
            k: ROWS as u32,
            first_page: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(browse.doc_ids, expected);
    let fetched = node
        .get_documents(GetDocumentsRequest {
            doc_ids: (0..ROWS as u64).collect(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        fetched
            .documents
            .iter()
            .map(|doc| doc.doc_id)
            .collect::<Vec<_>>(),
        expected
    );
    let rescored = node
        .exact_vector_rescore(ExactVectorRescoreRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            vector: vector.to_vec(),
            candidate_ids: (0..ROWS as u64).collect(),
            max_logical_bytes: 0,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let mut ids = rescored
        .hits
        .iter()
        .map(|hit| hit.doc_id)
        .collect::<Vec<_>>();
    ids.sort_unstable();
    assert_eq!(ids, expected);
    let coordinator = CoordinatorServiceImpl::new(vec![addr.to_owned()]).with_bm25(
        Some(pipestream_search::analyzer::NATIVE_ANALYSIS_BACKEND.into()),
        Default::default(),
    );
    let lexical = SearchService::bm25_search(
        &coordinator,
        Request::new(Bm25SearchRequest {
            text: "common".into(),
            k: ROWS as u32,
            analysis: Some(pipestream_search::analyzer::body_spec()),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .into_inner();
    let mut ids = lexical
        .hits
        .iter()
        .map(|hit| hit.doc_id)
        .collect::<Vec<_>>();
    ids.sort_unstable();
    assert_eq!(ids, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn descending_deletes_and_replacement_stay_hidden_after_reopen() {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "protomolt_descending_mutations_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let config = NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        index_path: Some(dir.join("shard.vector")),
        analysis_addr: Some(pipestream_search::analyzer::NATIVE_ANALYSIS_BACKEND.into()),
        ..Default::default()
    };
    let corpus = common::unit_vectors(ROWS, DIM, 0xD311_7002);
    let (shift, scale) = common::fit_calibration(DIM, 4, &corpus);
    let (addr, handle) = common::start_empty_node(config.clone()).await;
    let mut node = NodeServiceClient::connect(addr.clone()).await.unwrap();
    node.configure_vector_backend(pipestream_search::harness::embedded_backend_request(
        DIM, 4, &shift, &scale,
    ))
    .await
    .unwrap();
    node.add_documents(tokio_stream::iter((0..ROWS).map(|id| {
        AddDocumentsRequest {
            text: format!("common row {id}"),
            analysis: Some(pipestream_search::analyzer::body_spec()),
            ..Default::default()
        }
    })))
    .await
    .unwrap();
    let model = pipestream_search::harness::TEST_MODEL;
    let vectors = [AddVectorsRequest::vectors_only(
        corpus.clone(),
        DIM as u32,
        model,
    )];
    let added = pipestream_search::harness::add_vectors(&node, tokio_stream::iter(vectors));
    added.await.unwrap();
    let deleted = node
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![129, 64, 0],
            expected_wal_generation: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!((deleted.deleted, deleted.already_deleted), (3, 0));
    node.commit_replacements(CommitReplacementsRequest {
        replacements: vec![Replacement {
            old_doc_id: 1,
            new_doc_id: 130,
        }],
        expected_wal_generation: None,
    })
    .await
    .unwrap();
    let retried = node
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![0, 1, 64, 129],
            expected_wal_generation: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!((retried.deleted, retried.already_deleted), (0, 4));
    assert_eq!(retried.live_revision, deleted.live_revision + 1);

    assert_visible(&addr, &corpus[..DIM]).await;
    node.flush(FlushRequest {}).await.unwrap();
    drop(node);
    handle.abort();
    let _ = handle.await;
    let (addr, handle) = common::start_opened_node(config).await;
    assert_visible(&addr, &corpus[..DIM]).await;
    handle.abort();
    let _ = handle.await;
    std::fs::remove_dir_all(dir).unwrap();
}

fn fp32_balanced_query(vector: &[f32], k: u32) -> QueryRequest {
    QueryRequest {
        k,
        selection_k: k,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Search(SearchQuery {
                id: "dense".into(),
                query: Some(search_query::Query::Dense(DenseQuery {
                    field: "vector".into(),
                    embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                    vector: vector.to_vec(),
                    execution_mode: pipestream_search::pb::DenseExecutionMode::Balanced as i32,
                    precision: pipestream_search::pb::DensePrecisionRequest::Fp32 as i32,
                    ..Default::default()
                })),
            })),
        }),
        ..Default::default()
    }
}

/// Health, term statistics, browse, documents, values and exact rescoring
/// on the node all hide deleted row 0.
async fn check_node_reads_hide_row_0(
    node: &mut NodeServiceClient<tonic::transport::Channel>,
    corpus: &[f32],
) {
    let health = node.health(HealthRequest {}).await.unwrap().into_inner();
    assert_eq!((health.live_docs, health.deleted_docs), (3, 1));
    let stats = node
        .term_stats(TermStatsRequest {
            version_only: false,
            visibility: None,
            terms: vec!["common".into()],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(stats.doc_count, 3);
    assert_eq!(stats.doc_frequencies, vec![3]);

    let browse = node
        .browse_shard(BrowseShardRequest {
            k: 10,
            first_page: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(browse.doc_ids, vec![1, 2, 3]);
    assert!(node
        .get_documents(GetDocumentsRequest {
            doc_ids: vec![0],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .documents
        .is_empty());
    assert!(node
        .fetch_values(FetchValuesRequest {
            candidate_ids: vec![0],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .rows
        .is_empty());
    assert!(node
        .exact_vector_rescore(ExactVectorRescoreRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            vector: corpus[..DIM].to_vec(),
            candidate_ids: vec![0],
            max_logical_bytes: 0,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .hits
        .is_empty());
}

/// Lexical search and the exact dense query through the coordinator both
/// hide deleted row 0.
async fn check_searches_hide_row_0(coordinator: &CoordinatorServiceImpl, corpus: &[f32]) {
    let lexical = SearchService::bm25_search(
        coordinator,
        Request::new(Bm25SearchRequest {
            text: "common".into(),
            k: 10,
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(
        lexical
            .hits
            .iter()
            .map(|hit| hit.doc_id)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );

    let exact = SearchService::query(
        coordinator,
        Request::new(fp32_balanced_query(&corpus[..DIM], 4)),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(exact.hits.len(), 3);
    assert!(exact.hits.iter().all(|hit| hit.doc_id != 0));
}

/// Append a replacement document: committing it over row 1 is refused until
/// its vector lands, then commits once, and a retry is already committed.
async fn replace_row_1_once_its_vector_lands(
    node: &mut NodeServiceClient<tonic::transport::Channel>,
    corpus: &[f32],
) {
    node.add_documents(tokio_stream::iter(vec![AddDocumentsRequest {
        text: "common replacement".into(),
        ..Default::default()
    }]))
    .await
    .unwrap();
    let incomplete = node
        .commit_replacements(CommitReplacementsRequest {
            expected_wal_generation: None,
            replacements: vec![Replacement {
                old_doc_id: 1,
                new_doc_id: 4,
            }],
        })
        .await
        .unwrap_err();
    assert_eq!(incomplete.code(), tonic::Code::FailedPrecondition);
    assert!(incomplete.message().contains("every active"));
    pipestream_search::harness::add_vectors(
        node,
        tokio_stream::iter(vec![AddVectorsRequest::vectors_only(
            corpus[4 * DIM..].to_vec(),
            DIM as u32,
            pipestream_search::harness::TEST_MODEL,
        )]),
    )
    .await
    .unwrap();
    let replacement = node
        .commit_replacements(CommitReplacementsRequest {
            expected_wal_generation: None,
            replacements: vec![Replacement {
                old_doc_id: 1,
                new_doc_id: 4,
            }],
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        (replacement.committed, replacement.already_committed),
        (1, 0)
    );
    let replacement_retry = node
        .commit_replacements(CommitReplacementsRequest {
            expected_wal_generation: None,
            replacements: vec![Replacement {
                old_doc_id: 1,
                new_doc_id: 4,
            }],
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        (
            replacement_retry.committed,
            replacement_retry.already_committed
        ),
        (0, 1)
    );
}

/// After the replacement, browse shows rows 2, 3 and 4, and the flushed
/// live-docs sidecar marks rows 0 and 1 deleted.
async fn check_rows_0_and_1_stay_deleted(
    node: &mut NodeServiceClient<tonic::transport::Channel>,
    index_path: &std::path::Path,
) {
    let browse = node
        .browse_shard(BrowseShardRequest {
            k: 10,
            first_page: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(browse.doc_ids, vec![2, 3, 4]);
    node.flush(FlushRequest {}).await.unwrap();
    let persisted = pipestream_search::live_docs::LiveDocs::open(
        &pipestream_search::node::live_docs_sidecar_path(index_path),
    )
    .unwrap();
    assert!(persisted.is_deleted(0));
    assert!(persisted.is_deleted(1));
    assert_eq!(persisted.deleted_count(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_and_append_then_replace_are_consistent_across_read_paths() {
    let (analysis, analysis_handle) = common::mock::start_mock_analysis().await;
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("protomolt_mutations_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let index_path = dir.join("shard.vector");
    let corpus = common::unit_vectors(5, DIM, 0xD311_7001);
    let (shift, scale) = common::fit_calibration(DIM, 4, &corpus);
    let (addr, node_handle) = common::start_empty_node(NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        index_path: Some(index_path.clone()),
        analysis_addr: Some(analysis.clone()),
        ..Default::default()
    })
    .await;
    let mut node = NodeServiceClient::connect(addr.clone()).await.unwrap();
    node.configure_vector_backend(pipestream_search::harness::embedded_backend_request(
        DIM, 4, &shift, &scale,
    ))
    .await
    .unwrap();
    node.add_documents(tokio_stream::iter((0..4).map(|id| AddDocumentsRequest {
        text: format!("common row {id}"),
        ..Default::default()
    })))
    .await
    .unwrap();
    pipestream_search::harness::add_vectors(
        &node,
        tokio_stream::iter(vec![AddVectorsRequest::vectors_only(
            corpus[..4 * DIM].to_vec(),
            DIM as u32,
            pipestream_search::harness::TEST_MODEL,
        )]),
    )
    .await
    .unwrap();
    node.flush(FlushRequest {}).await.unwrap();

    let deleted = node
        .delete_documents(DeleteDocumentsRequest {
            expected_wal_generation: None,
            doc_ids: vec![0],
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!((deleted.deleted, deleted.already_deleted), (1, 0));
    let idempotent = node
        .delete_documents(DeleteDocumentsRequest {
            expected_wal_generation: None,
            doc_ids: vec![0],
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!((idempotent.deleted, idempotent.already_deleted), (0, 1));
    assert_eq!(idempotent.live_revision, deleted.live_revision);

    check_node_reads_hide_row_0(&mut node, &corpus).await;

    let coordinator = CoordinatorServiceImpl::new(vec![addr.clone()])
        .with_bm25(Some(analysis), Default::default());
    check_searches_hide_row_0(&coordinator, &corpus).await;

    replace_row_1_once_its_vector_lands(&mut node, &corpus).await;

    check_rows_0_and_1_stay_deleted(&mut node, &index_path).await;

    node_handle.abort();
    analysis_handle.abort();
    let _ = std::fs::remove_dir_all(dir);
}
