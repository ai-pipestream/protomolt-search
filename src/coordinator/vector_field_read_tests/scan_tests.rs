//! Scoped scan modes, scan receipts and pushed boolean dense domains.

use super::*;

#[tokio::test]
async fn every_scoped_scan_mode_uses_the_same_authorized_read_set() {
    let owner = CoordinatorServiceImpl::with_local_nodes(vec![node(0, false), node(100, false)]);
    let mut decision = access("semantic", FieldAction::Use);
    decision
        .field_permissions
        .as_mut()
        .unwrap()
        .grants
        .push(FieldGrant {
            field: "parent_id".into(),
            actions: vec![FieldAction::Use as i32, FieldAction::Disclose as i32],
        });
    let reader = owner
        .for_access(Some(&decision), "bm25_search")
        .unwrap()
        .for_vector_field("semantic", crate::harness::TEST_MODEL)
        .unwrap();
    let vector = vec![0.25; 16];
    let filters = RequestFilters::compile(&[], "").unwrap();
    let classic = reader
        .fanout_search("scoped-classic", &vector, 4, false, &filters)
        .await
        .unwrap();
    let streaming = reader
        .fanout_stream_search("scoped-stream", &vector, 4, None, &filters)
        .await
        .unwrap();
    let collapsed = reader
        .fanout_search_collapse("scoped-collapse", &vector, 4, &filters)
        .await
        .unwrap();
    let stream_collapsed = reader
        .fanout_stream_search_collapse("scoped-stream-collapse", &vector, 4, &filters)
        .await
        .unwrap();
    let reference = owner
        .dense_signal(&vector, &[0, 100], "semantic", crate::harness::TEST_MODEL)
        .await
        .unwrap();
    for hits in [
        &classic.hits,
        &streaming.hits,
        &collapsed.hits,
        &stream_collapsed.hits,
    ] {
        assert_eq!(hits.len(), 2);
        for hit in hits {
            assert_eq!(hit.score.to_bits(), reference[&hit.vector_id].to_bits());
        }
    }
    let forbidden = RequestFilters::compile(&[], "audience == 'private'").unwrap();
    assert_eq!(
        reader
            .fanout_search("denied-filter", &vector, 4, false, &forbidden)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let no_parent = owner
        .for_access(Some(&access("semantic", FieldAction::Use)), "bm25_search")
        .unwrap()
        .for_vector_field("semantic", crate::harness::TEST_MODEL)
        .unwrap();
    assert_eq!(
        no_parent
            .fanout_search_collapse("denied-parent", &vector, 4, &filters)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
}

#[tokio::test]
async fn incompatible_scan_receipts_refuse_before_provisional_disclosure() {
    let (progress, observed) = watch::channel(None);
    let reader = CoordinatorServiceImpl::with_local_nodes(vec![node(0, false), node(100, true)])
        .for_access(Some(&access("semantic", FieldAction::Use)), "bm25_search")
        .unwrap()
        .for_vector_field("semantic", crate::harness::TEST_MODEL)
        .unwrap()
        .with_query_progress(progress);
    let filters = RequestFilters::compile(&[], "").unwrap();
    let error = reader
        .fanout_stream_search("mixed-bindings", &[0.25; 16], 4, None, &filters)
        .await
        .err()
        .unwrap();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(observed.borrow().is_none());
}

#[tokio::test]
async fn a_scan_pinned_before_a_delete_still_reads_its_row() {
    let filters = RequestFilters::compile(&[], "").unwrap();
    let nodes = vec![node(0, false), node(100, false)];
    let reader = CoordinatorServiceImpl::with_local_nodes(nodes.clone())
        .for_access(Some(&access("semantic", FieldAction::Use)), "bm25_search")
        .unwrap()
        .for_vector_field("semantic", crate::harness::TEST_MODEL)
        .unwrap();
    let (pinned, _) = reader.pin_read_versions().await.unwrap();
    let delete = DeleteDocumentsRequest {
        doc_ids: vec![0],
        ..Default::default()
    };
    nodes[0]
        .delete_documents(Request::new(delete))
        .await
        .unwrap();
    for (reader, rows) in [(&pinned, vec![0, 100]), (&reader, vec![100])] {
        let scan = reader.fanout_search("as-of-read", &[0.25; 16], 4, false, &filters);
        let mut ids: Vec<u64> = scan
            .await
            .unwrap()
            .hits
            .iter()
            .map(|h| h.vector_id)
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, rows);
    }
}

#[tokio::test]
async fn pushed_boolean_dense_domains_preserve_optional_negative_and_vector_only_members() {
    use crate::pb::search_service_server::SearchService;
    let coordinator = CoordinatorServiceImpl::with_local_nodes(vec![
        node_rows(0, false, 2, 1),
        node_rows(100, false, 1, 2),
    ]);
    let docs = || SelectionQuery {
        node: Some(selection_query::Node::Filter(FilterQuery {
            id: "docs".into(),
            predicate: Some(filter_query::Predicate::Cel("audience != 'missing'".into())),
        })),
    };
    for exact in [false, true] {
        let dense = || SelectionQuery {
            node: Some(selection_query::Node::Search(SearchQuery {
                id: "dense".into(),
                query: Some(search_query::Query::Dense(DenseQuery {
                    field: "semantic".into(),
                    embedding_model: crate::harness::TEST_MODEL.into(),
                    vector: vec![0.25; 16],
                    execution_mode: crate::pb::DenseExecutionMode::Exhaustive as i32,
                    precision: if exact {
                        crate::pb::DensePrecisionRequest::Fp32 as i32
                    } else {
                        crate::pb::DensePrecisionRequest::Auto as i32
                    },
                    ..Default::default()
                })),
            })),
        };
        for (must, should, must_not, want) in [
            (vec![dense()], vec![], vec![], vec![0, 100, 101]),
            (vec![docs()], vec![dense()], vec![], vec![0, 1, 100]),
            (vec![], vec![docs(), dense()], vec![], vec![0, 1, 100, 101]),
            (vec![docs()], vec![], vec![dense()], vec![1]),
            (vec![], vec![], vec![dense()], vec![1]),
            (vec![dense()], vec![], vec![docs()], vec![101]),
        ] {
            let response = coordinator
                .query(Request::new(QueryRequest {
                    k: 10,
                    selection: Some(SelectionQuery {
                        node: Some(selection_query::Node::Boolean(BooleanQuery {
                            must,
                            should,
                            must_not,
                            ..Default::default()
                        })),
                    }),
                    ..Default::default()
                }))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(
                response
                    .hits
                    .iter()
                    .map(|hit| hit.doc_id)
                    .collect::<std::collections::BTreeSet<_>>(),
                want.into_iter().collect(),
                "exact={exact}"
            );
            for hit in response.hits.iter().filter(|hit| hit.doc_id == 1) {
                assert!(!hit.matched.iter().any(|id| id == "dense"));
                assert!(!hit.signals.iter().any(|signal| signal.id == "dense"));
                assert_eq!(hit.score, 0.0);
            }
        }
    }
}

#[tokio::test]
async fn a_scoped_stream_open_refuses_a_skip_mask() {
    let reader = CoordinatorServiceImpl::with_local_nodes(vec![node(0, false), node(100, false)])
        .for_access(Some(&access("semantic", FieldAction::Use)), "bm25_search")
        .unwrap()
        .for_vector_field("semantic", crate::harness::TEST_MODEL)
        .unwrap();
    let (pinned, _) = reader.pin_read_versions().await.unwrap();
    let filters = RequestFilters::compile(&[], "").unwrap();
    let open = StreamOpen::new(
        "scoped-mask",
        &[0.25; 16],
        None,
        Some(4),
        false,
        &filters,
        None,
    );
    let mask = crate::placement::ShardMask {
        skipped: vec![true, false],
        known: Vec::new(),
        implied: vec![Vec::new(); 2],
    };
    let error = pinned
        .open_stream_context(open.unwrap(), Some(&mask))
        .err()
        .expect("a scoped scan admits every shard");
    assert_eq!(error.code(), tonic::Code::Internal);
    assert_eq!(error.message(), "a scoped vector scan takes no skip mask");
}

/// A scoped scan reads the rows of no shard before every shard has begun. So
/// no shard may wait for memory that the unread rows of the others fill,
/// however little there is for how many shards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scoped_stream_over_many_shards_needs_no_room_for_all_of_them() {
    const ROWS: usize = 30_000;
    let answer = ROWS as u64 * 12;
    let backlog = crate::node::StreamBacklog::new(2 * answer);
    let shards = (0..5).map(|shard| {
        let config = crate::node::NodeConfig {
            vector_field: "semantic".into(),
            slot_offset: shard * ROWS as u64,
            facet_fields: vec!["audience".into()],
            stream_backlog: backlog.clone(),
            ..crate::harness::stated_embedding("test-model", 16)
        };
        node_of(config, false, ROWS as u32, ROWS, 1)
    });
    let mut decision = access("semantic", FieldAction::Use);
    decision.document_visibility = None;
    let reader = CoordinatorServiceImpl::with_local_nodes(shards.collect())
        .for_access(Some(&decision), "bm25_search")
        .unwrap()
        .for_vector_field("semantic", crate::harness::TEST_MODEL)
        .unwrap();
    let mut filters = RequestFilters::compile(&[], "").unwrap();
    for exact in [false, true] {
        filters.exact_fp32_scan = exact;
        let search = reader.fanout_stream_search("many", &[0.25; 16], ROWS as u32, None, &filters);
        let answer = tokio::time::timeout(std::time::Duration::from_secs(60), search).await;
        let answer = answer.expect("the shards wait for each other").unwrap();
        assert_eq!(answer.hits.len(), ROWS, "exact: {exact}");
        let ended = answer.summaries.iter().map(|summary| summary.end_reason());
        assert!(ended.eq([StreamEndReason::Exhausted; 5]), "exact: {exact}");
    }
}
