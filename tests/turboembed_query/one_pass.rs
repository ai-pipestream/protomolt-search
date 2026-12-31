//! Fixture and query helpers for the one-pass structured-filter test.

use super::*;
use pipestream_search::harness::TEST_MODEL;
use pipestream_search::pb::QuerySort;

mod filters_alone;
mod filters_and_words;
mod listing_loss;
mod relative_dates;

/// Two words and three filters.
pub(super) const FILTERED_TEXT: &str = "lithium batteries $5000 25 kg in 2024";

/// `coordinator` reading filters from the text of a query.
pub(super) fn reading_filters(coordinator: CoordinatorServiceImpl) -> CoordinatorServiceImpl {
    coordinator
        .with_bm25(Some(TURBO_ANALYSIS_BACKEND.to_string()), Default::default())
        .with_one_pass_query(OnePassQueryBuilder::new, full_nlp_spec())
        .unwrap()
}

/// `bind_one_pass_query` across money, quantity, year, place, entity and a
/// caller CEL: every structured filter lands in the synthesized CEL.
pub(super) fn check_bind_one_pass_query(
    analyzer: &turbo_client::OnePassQueryAnalyzer,
    nlp_spec: &NlpColumnSpec,
) {
    let plan = analyzer
        .analyze("lithium batteries $5000 25 kg in 2024 Berlin ops@acme.example")
        .unwrap();
    let bound = bind_one_pass_query(&plan, nlp_spec, Some("tier == 1")).unwrap();
    assert!(
        bound.synthesized_cel.contains("money[\"USD\"] == 5000.0"),
        "synthesized CEL: {}",
        bound.synthesized_cel
    );
    assert!(
        bound.synthesized_cel.contains("qty[\"kg\"] == 25.0"),
        "synthesized CEL: {}",
        bound.synthesized_cel
    );
    assert!(
        bound.synthesized_cel.contains("doc_date >="),
        "synthesized CEL: {}",
        bound.synthesized_cel
    );
    assert!(
        bound.synthesized_cel.contains("in geo_spine"),
        "synthesized CEL: {}",
        bound.synthesized_cel
    );
    assert!(bound.filter_expr.is_some());
    assert!(bound.estimated_selectivity < 0.25);
}

/// Start shard `shard` of the two with the NLP columns: calibrated, holding
/// documents `2 * shard` and the next with tier 1, and their vectors.
pub(super) async fn start_shard(
    shard: usize,
    nlp_spec: &NlpColumnSpec,
    docs: &[&str],
    corpus_vecs: &[f32],
    cal: (&[f32], &[f32]),
) -> Arc<NodeServiceImpl> {
    let node = Arc::new(
        NodeServiceImpl::new(None, nlp_node_config((shard * 2) as u64))
            .with_nlp_columns(nlp_spec.clone()),
    );
    let mut link = NodeLink::local(Arc::clone(&node));
    link.configure_vector_backend(pipestream_search::harness::embedded_backend_request(
        DIM, 4, cal.0, cal.1,
    ))
    .await
    .unwrap();

    let doc_reqs: Vec<AddDocumentsRequest> = (0..2usize)
        .map(|local| {
            let id = shard * 2 + local;
            AddDocumentsRequest {
                text: docs[id].to_string(),
                analysis: Some(body_spec()),
                integers: vec![IntegerValue {
                    field: "tier".into(),
                    value: 1,
                }],
                ..Default::default()
            }
        })
        .collect();
    link.add_documents(tokio_stream::iter(doc_reqs))
        .await
        .unwrap();

    let start = shard * 2 * DIM;
    pipestream_search::harness::add_vectors(
        &link,
        tokio_stream::iter(vec![AddVectorsRequest::vectors_only(
            corpus_vecs[start..start + 2 * DIM].to_vec(),
            DIM as u32,
            TEST_MODEL,
        )]),
    )
    .await
    .unwrap();
    node
}

/// The OR of an exact dense leaf for `vector` and a lexical leaf over
/// `text`, fused by RRF.
pub(super) async fn composite_or_query(
    coord: &CoordinatorServiceImpl,
    vector: &[f32],
    text: &str,
) -> pipestream_search::pb::QueryResponse {
    let dense = SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: "vec".into(),
            query: Some(search_query::Query::Dense(DenseQuery {
                field: "vector".into(),
                embedding_model: TEST_MODEL.into(),
                vector: vector.to_vec(),
                execution_mode: pipestream_search::pb::DenseExecutionMode::Exhaustive as i32,
                ..Default::default()
            })),
        })),
    };
    SearchService::query(
        coord,
        Request::new(QueryRequest {
            k: 10,
            selection_k: 10,
            selection: Some(SelectionQuery {
                node: Some(selection_query::Node::Composite(CompositeSearchStrategy {
                    operator: SelectionOperator::Or as i32,
                    clauses: vec![
                        dense,
                        SelectionQuery {
                            node: Some(selection_query::Node::Search(SearchQuery {
                                id: "lex".into(),
                                query: Some(search_query::Query::Lexical(LexicalQuery {
                                    text: text.into(),
                                    analysis: Some(body_spec()),
                                    ..Default::default()
                                })),
                            })),
                        },
                    ],
                    scoring: Some(SelectionScoreStrategy {
                        strategy: Some(
                            selection_score_strategy::Strategy::Rrf(RrfScore::default()),
                        ),
                    }),
                })),
            }),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .into_inner()
}

/// The lexical leaf over `text`, top 10 by `sort`, or by relevance.
pub(super) async fn lexical_query(
    coord: &CoordinatorServiceImpl,
    text: &str,
    sort: Vec<QuerySort>,
) -> pipestream_search::pb::QueryResponse {
    SearchService::query(
        coord,
        Request::new(QueryRequest {
            k: 10,
            selection: Some(SelectionQuery {
                node: Some(selection_query::Node::Search(SearchQuery {
                    id: "lex".into(),
                    query: Some(search_query::Query::Lexical(LexicalQuery {
                        text: text.into(),
                        analysis: Some(body_spec()),
                        ..Default::default()
                    })),
                })),
            }),
            sort,
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .into_inner()
}

/// Doc 3's exact dense leaf with the inline filters as query text, top 10.
pub(super) async fn dense_query_with_text(
    dense_coord: &CoordinatorServiceImpl,
    doc3_vec: Vec<f32>,
) -> pipestream_search::pb::QueryResponse {
    SearchService::query(
        dense_coord,
        Request::new(QueryRequest {
            k: 10,
            selection_k: 10,
            selection: Some(SelectionQuery {
                node: Some(selection_query::Node::Search(SearchQuery {
                    id: "vec".into(),
                    query: Some(search_query::Query::Dense(DenseQuery {
                        field: "vector".into(),
                        embedding_model: TEST_MODEL.into(),
                        vector: doc3_vec,
                        execution_mode: pipestream_search::pb::DenseExecutionMode::Exhaustive
                            as i32,
                        query_text: FILTERED_TEXT.into(),
                        ..Default::default()
                    })),
                })),
            }),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .into_inner()
}
