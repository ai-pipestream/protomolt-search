mod common;

use pipestream_search::harness::TEST_MODEL;
use pipestream_search::{
    analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND},
    coordinator::CoordinatorServiceImpl,
    node::NodeConfig,
    pb::{node_service_client::NodeServiceClient, search_service_server::SearchService, *},
    visibility::VisibilityScope,
};
use tonic::transport::Channel;

fn visibility(column: &str) -> DocumentVisibility {
    DocumentVisibility {
        filter: Some(FilterExpr {
            expr: Some(filter_expr::Expr::Facet(FacetPredicate {
                column: column.into(),
                values: vec!["public".into()],
            })),
        }),
    }
}

async fn scan(
    client: &mut NodeServiceClient<Channel>,
    field: &str,
    cap: u64,
) -> SuggestTermsResponse {
    let response = client
        .suggest_terms(SuggestTermsRequest {
            field: field.into(),
            prefix: "a".into(),
            max_scan: cap,
            visibility: Some(visibility("audience")),
        })
        .await
        .unwrap()
        .into_inner();
    VisibilityScope::new(Some(&visibility("audience")))
        .unwrap()
        .validate_echo(
            &response.visibility_fingerprint,
            &response.visibility_columns_known,
        )
        .unwrap();
    assert_eq!(response.visibility_columns_known, vec![true]);
    assert_eq!(response.tombstoned_rows, 0);
    response
}

async fn visible_values(
    client: &mut NodeServiceClient<Channel>,
    count: usize,
) -> FetchValuesRequest {
    let request = FetchValuesRequest {
        candidate_ids: (0..5).collect(),
        projections: vec![CompiledProjection {
            name: "audience".into(),
            expr: Some(pipestream_search::cel::compile_value("audience").unwrap()),
        }],
        visibility: Some(visibility("audience")),
        ..Default::default()
    };
    let response = client
        .fetch_values(request.clone())
        .await
        .unwrap()
        .into_inner();
    VisibilityScope::new(request.visibility.as_ref())
        .unwrap()
        .validate_echo(
            &response.visibility_fingerprint,
            &response.visibility_columns_known,
        )
        .unwrap();
    assert_eq!(response.rows.len(), count);
    assert!(response.rows.iter().all(
        |row| row.values[0].value == Some(projected_value::Value::StringValue("public".into()))
    ));
    FetchValuesRequest {
        expected_stats_epoch: response.stats_epoch,
        expected_stats_incarnation: response.stats_incarnation,
        ..request
    }
}

/// Write `rows` two at a time, each document with a title field and its
/// audience facet, each pair followed by its `dim`-dimension vectors.
async fn write_rows(
    client: &mut NodeServiceClient<Channel>,
    rows: &[(&str, &str)],
    vectors: &[f32],
    dim: usize,
) {
    for (i, batch) in rows.chunks(2).enumerate() {
        client
            .add_documents(tokio_stream::iter(
                batch
                    .iter()
                    .map(|(text, audience)| AddDocumentsRequest {
                        text: (*text).into(),
                        analysis: Some(body_spec()),
                        fields: vec![DocumentField {
                            field: "title".into(),
                            text: (*text).into(),
                            analysis: Some(body_spec()),
                        }],
                        facets: vec![FacetValue {
                            field: "audience".into(),
                            value: (*audience).into(),
                        }],
                        ..Default::default()
                    })
                    .collect::<Vec<_>>(),
            ))
            .await
            .unwrap();
        pipestream_search::harness::add_vectors(
            client,
            tokio_stream::iter([AddVectorsRequest::vectors_only(
                vectors[i * 2 * dim..(i * 2 + batch.len()) * dim].to_vec(),
                dim as u32,
                TEST_MODEL,
            )]),
        )
        .await
        .unwrap();
    }
}

/// Over sealed parts and the live tail, both fields list only the terms
/// of visible documents, and a cap below the visible count lists none.
async fn check_visible_dictionaries(client: &mut NodeServiceClient<Channel>) {
    for field in ["body", "title"] {
        let full = scan(client, field, 3).await;
        assert_eq!(
            full.entries
                .iter()
                .map(|e| (e.term.as_str(), e.df))
                .collect::<Vec<_>>(),
            vec![("alpha", 4), ("amber", 1), ("azur", 1)]
        );
        let over = scan(client, field, 2).await;
        assert_eq!(over.count, 3);
        assert!(over.entries.is_empty());
        let prefix = client
            .expand_term_prefix(ExpandTermPrefixRequest {
                field: field.into(),
                prefix: "a".into(),
                cap: 2,
                visibility: Some(visibility("audience")),
                as_of: None,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(prefix.count, 3);
        assert!(prefix.terms.is_empty());
        VisibilityScope::new(Some(&visibility("audience")))
            .unwrap()
            .validate_echo(
                &prefix.visibility_fingerprint,
                &prefix.visibility_columns_known,
            )
            .unwrap();
    }
}

/// Compact away the two tombstones: a cursor and a values request taken
/// before the compaction both refuse after it.
async fn compact_and_check_stale_reads(
    client: &mut NodeServiceClient<Channel>,
    coordinator: &CoordinatorServiceImpl,
    before_compaction: FetchValuesRequest,
) {
    let mut cursor_query = QueryRequest {
        k: 1,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Filter(FilterQuery {
                id: "visible".into(),
                predicate: Some(filter_query::Predicate::Cel("audience == 'public'".into())),
            })),
        }),
        ..Default::default()
    };
    let page = SearchService::query(coordinator, tonic::Request::new(cursor_query.clone()))
        .await
        .unwrap()
        .into_inner();
    assert!(!page.next_cursor.is_empty());
    cursor_query.cursor = page.next_cursor;
    let compacted = client
        .compact_shard(CompactShardRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(compacted.tombstones_reclaimed, 2);
    let stale_cursor = SearchService::query(coordinator, tonic::Request::new(cursor_query))
        .await
        .unwrap_err();
    assert!(stale_cursor
        .message()
        .contains("cursor data context changed"));
    assert_eq!(
        client
            .fetch_values(before_compaction)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
}

/// An unindexed field is unknown and empty, an empty grant is malformed,
/// and a grant naming an absent column matches no document.
async fn check_unknown_and_malformed_scans(client: &mut NodeServiceClient<Channel>) {
    let unknown = scan(client, "not_indexed", 3).await;
    assert!(!unknown.known);
    assert!(unknown.entries.is_empty());
    let malformed = client
        .suggest_terms(SuggestTermsRequest {
            field: "body".into(),
            prefix: "a".into(),
            max_scan: 3,
            visibility: Some(DocumentVisibility::default()),
        })
        .await
        .unwrap_err();
    assert_eq!(malformed.code(), tonic::Code::InvalidArgument);
    let missing = client
        .suggest_terms(SuggestTermsRequest {
            field: "body".into(),
            prefix: "a".into(),
            max_scan: 3,
            visibility: Some(visibility("absent_grant_column")),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(missing.visibility_columns_known, vec![false]);
    assert!(missing.entries.is_empty());
}

/// Delete the first two documents: the body dictionary drops the first's
/// terms, the second's (never visible) change nothing, and a flush keeps
/// the result. Returns that dictionary.
async fn delete_two_and_check_the_body_dictionary(
    client: &mut NodeServiceClient<Channel>,
) -> SuggestTermsResponse {
    client
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![0],
            expected_wal_generation: None,
        })
        .await
        .unwrap();
    let after = scan(client, "body", 3).await;
    assert_eq!(
        after
            .entries
            .iter()
            .map(|e| (e.term.as_str(), e.df))
            .collect::<Vec<_>>(),
        vec![("alpha", 3), ("azur", 1)]
    );
    client
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![1],
            expected_wal_generation: None,
        })
        .await
        .unwrap();
    assert_eq!(scan(client, "body", 3).await, after);
    client.flush(FlushRequest {}).await.unwrap();
    assert_eq!(scan(client, "body", 3).await, after);
    after
}

#[tokio::test]
async fn visible_dictionaries_survive_segments_deletes_compaction_and_reopen() {
    let rows = [
        ("alpha amber", "public"),
        ("alpha algebra alien secret", "private"),
        ("alpha azure", "public"),
        ("alpha", "public"),
        ("alpha", "public"),
    ];
    const DIM: usize = 16;
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "granted-dictionary-segments-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(16),
        index_path: Some(dir.join("shard.tv")),
        seal_tail_docs: 2,
        wal: true,
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        bm25_fields: vec!["body".into(), "title".into()],
        facet_fields: vec!["audience".into()],
        ..Default::default()
    };
    let vectors = common::unit_vectors(rows.len(), DIM, 9036);
    let (shift, scale) = common::fit_calibration(DIM, 4, &vectors);
    let (addr, handle) = common::start_empty_node(cfg.clone()).await;
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    let coordinator = CoordinatorServiceImpl::new(vec![addr]);
    client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, 4, &shift, &scale,
        ))
        .await
        .unwrap();
    write_rows(&mut client, &rows, &vectors, DIM).await;
    // The segmented case still includes sealed parts and a live tail.
    visible_values(&mut client, 4).await;
    check_visible_dictionaries(&mut client).await;
    client.flush(FlushRequest {}).await.unwrap();
    let after = delete_two_and_check_the_body_dictionary(&mut client).await;
    let before_compaction = visible_values(&mut client, 3).await;
    compact_and_check_stale_reads(&mut client, &coordinator, before_compaction).await;
    let before_restart = visible_values(&mut client, 3).await;
    assert_eq!(scan(&mut client, "body", 3).await, after);
    client.flush(FlushRequest {}).await.unwrap();
    drop(client);
    handle.abort();
    let _ = handle.await;
    let (addr, handle) = common::start_opened_node(cfg).await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    assert_eq!(
        client
            .fetch_values(before_restart)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    visible_values(&mut client, 3).await;
    assert_eq!(scan(&mut client, "body", 3).await, after);
    assert_eq!(scan(&mut client, "title", 3).await, after);
    check_unknown_and_malformed_scans(&mut client).await;
    handle.abort();
    let _ = handle.await;
    std::fs::remove_dir_all(&dir).unwrap();
}
