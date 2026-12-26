//! A query of nothing but filter words returns every document its filters
//! keep: those that contain the words first, then the others by id.

use super::*;
use pipestream_search::pb::{
    CollapseSpec, MapFacetEntry, MapNumericEntry, NamedProjection, PhraseMatch, QueryResponse,
};

const JANUARY_2024: i64 = 1_704_067_200;
const DAY: i64 = 86_400;

/// Document 0 to 5: its text, the second of its date, and whether it is in
/// Berlin and costs $5000. Only 1 and 2 hold the words of the filters.
pub(super) const DOCS: [(&str, i64, bool); 6] = [
    ("product recalls", JANUARY_2024 + 60 * DAY, true),
    (
        "recalls in 2024 from Berlin for the $5000",
        JANUARY_2024 + 30 * DAY,
        true,
    ),
    (
        "recalls in 2024 from Berlin for the $5000",
        JANUARY_2024 - DAY,
        false,
    ),
    ("notes", JANUARY_2024, true),
    ("the who tour", JANUARY_2024 - 2 * DAY, false),
    ("minutes", JANUARY_2024 + 90 * DAY, true),
];

/// The key the query analyzer looks a place up by.
fn place_key(place: &str) -> String {
    let analyzer = OnePassQueryBuilder::new().build().unwrap();
    let plan = analyzer.analyze(place).unwrap();
    let bound = bind_one_pass_query(&plan, &full_nlp_spec(), None).unwrap();
    let quoted = bound.synthesized_cel.split('"').nth(1);
    quoted.expect("a key of the place column").to_string()
}

/// A node over [`DOCS`] with a vector each, its slots starting at
/// `slot_offset`.
pub(super) async fn loaded_node(slot_offset: u64, vectors: &[f32]) -> NodeServiceImpl {
    let config = NodeConfig {
        position_fields: vec!["body".into()],
        ..nlp_node_config(slot_offset)
    };
    let node = NodeServiceImpl::new(None, config);
    let mut link = NodeLink::local(Arc::new(node.clone()));
    let (shift, scale) = fit_calibration(DIM, 4, vectors);
    link.configure_vector_backend(pipestream_search::harness::embedded_backend_request(
        DIM, 4, &shift, &scale,
    ))
    .await
    .unwrap();
    let berlin = place_key("Berlin");
    let docs = DOCS.map(|(text, seconds, matches)| {
        let integer = |field: &str, value| IntegerValue {
            field: field.into(),
            value,
        };
        let mut doc = AddDocumentsRequest {
            text: text.into(),
            analysis: Some(body_spec()),
            integers: vec![integer("doc_date", seconds * 1_000_000)],
            ..Default::default()
        };
        if matches {
            doc.integers.push(integer("tier", 1));
            doc.map_facets = vec![MapFacetEntry {
                field: "geo_spine".into(),
                key: berlin.clone(),
                ..Default::default()
            }];
            doc.map_numerics = vec![MapNumericEntry {
                field: "money".into(),
                key: "USD".into(),
                value: 5000.0,
            }];
        }
        doc
    });
    link.add_documents(tokio_stream::iter(docs)).await.unwrap();
    let vectors_request = AddVectorsRequest::vectors_only(vectors.to_vec(), DIM as u32, TEST_MODEL);
    link.add_vectors(tokio_stream::iter(vec![vectors_request]))
        .await
        .unwrap();
    node
}

/// `coordinator` reading filters from the text of a query.
pub(super) fn reading_filters(coordinator: CoordinatorServiceImpl) -> CoordinatorServiceImpl {
    let analyzer = OnePassQueryBuilder::new().build().unwrap();
    coordinator
        .with_bm25(Some(TURBO_ANALYSIS_BACKEND.to_string()), Default::default())
        .with_one_pass_query(analyzer, full_nlp_spec())
}

/// One shard over [`DOCS`] behind the one-pass analyzer, and its vectors.
async fn coordinator() -> (CoordinatorServiceImpl, Vec<f32>) {
    let vectors = unit_vectors(DOCS.len(), DIM, 11);
    let node = Arc::new(loaded_node(0, &vectors).await);
    let coordinator = reading_filters(CoordinatorServiceImpl::with_local_nodes(vec![node]));
    (coordinator, vectors)
}

pub(super) fn ids(response: &QueryResponse) -> Vec<u64> {
    response.hits.iter().map(|hit| hit.doc_id).collect()
}

/// A lexical leaf over `text`, `k` at a time.
pub(super) fn lexical(text: &str, k: u32) -> QueryRequest {
    QueryRequest {
        k,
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
        ..Default::default()
    }
}

async fn answer(coordinator: &CoordinatorServiceImpl, request: QueryRequest) -> QueryResponse {
    SearchService::query(coordinator, Request::new(request))
        .await
        .unwrap()
        .into_inner()
}

/// The three routes that search a text, each over queries whose filters keep
/// documents 0, 1, 3 and 5.
#[tokio::test]
async fn every_document_the_filters_keep_is_returned() {
    let (coordinator, vectors) = coordinator().await;
    let by_date = QuerySort {
        column: "doc_date".into(),
        ..Default::default()
    };
    for text in [
        "in 2024",
        "2024",
        "from Berlin",
        "the $5000",
        "from Berlin in 2024",
        "the who in 2024",
    ] {
        let found = lexical_query(&coordinator, text, Vec::new()).await;
        assert_eq!(ids(&found), [1, 0, 3, 5], "{text}");
        assert_eq!(found.executed, "bm25_search+browse", "{text}");
        let (first, rest) = found.hits.split_first().unwrap();
        assert!(first.score > 0.0 && first.matched == ["lex"], "{text}");
        let unscored = |hit: &pipestream_search::pb::QueryHit| {
            hit.score == 0.0 && hit.signals.is_empty() && hit.matched.is_empty()
        };
        assert!(rest.iter().all(unscored), "{text}: {rest:?}");

        let sorted = lexical_query(&coordinator, text, vec![by_date.clone()]).await;
        assert_eq!(ids(&sorted), [3, 1, 0, 5], "{text} by date");
        assert_eq!(sorted.executed, "browse", "{text} by date");

        let hybrid = composite_or_query(&coordinator, &vectors[..DIM], text).await;
        let hybrid = ids(&hybrid).into_iter().collect::<BTreeSet<_>>();
        assert_eq!(hybrid, BTreeSet::from([0, 1, 3, 5]), "{text} hybrid");
    }
}

/// With a word that no filter stands for, or without a filter, a document
/// has to contain the words; so it does under a phrase constraint.
#[tokio::test]
async fn words_no_filter_stands_for_still_decide() {
    let (coordinator, _) = coordinator().await;
    let found = lexical_query(&coordinator, "recalls in 2024", Vec::new()).await;
    assert_eq!(ids(&found), [0, 1]);
    let found = lexical_query(&coordinator, "who", Vec::new()).await;
    assert_eq!(
        (ids(&found), found.executed.as_str()),
        (vec![4], "bm25_search")
    );
    let found = lexical_query(&coordinator, "the who", Vec::new()).await;
    assert_eq!(ids(&found), [4, 1, 2]);

    let mut phrase = lexical("in 2024", 10);
    let Some(selection_query::Node::Search(leaf)) = &mut phrase.selection.as_mut().unwrap().node
    else {
        unreachable!()
    };
    let Some(search_query::Query::Lexical(query)) = &mut leaf.query else {
        unreachable!()
    };
    query.phrase = Some(PhraseMatch::default());
    assert_eq!(ids(&answer(&coordinator, phrase).await), [1]);
}

/// Pages, projections, explanations and groups go on past the documents
/// that contain the words.
#[tokio::test]
async fn unscored_documents_page_project_explain_and_collapse() {
    let (coordinator, _) = coordinator().await;
    let mut request = lexical("in 2024", 3);
    request.explain = true;
    request.projections = vec![NamedProjection {
        name: "date".into(),
        expression: "doc_date".into(),
    }];
    let mut seen = Vec::new();
    loop {
        let page = answer(&coordinator, request.clone()).await;
        for hit in &page.hits {
            let explained = hit.explain.as_ref().unwrap();
            assert_eq!(explained.value as f32, hit.score, "{explained:?}");
            let date = hit.projected[0].value.clone();
            seen.push((hit.rank, hit.doc_id, date));
        }
        if page.next_cursor.is_empty() {
            break;
        }
        request.cursor = page.next_cursor;
    }
    let date = |id: usize| {
        let micros = DOCS[id].1 * 1_000_000;
        Some(pipestream_search::pb::projected_value::Value::IntValue(
            micros,
        ))
    };
    let expected = [1, 0, 3, 5].map(|id| (id as u64, date(id)));
    let expected = (1..)
        .zip(expected)
        .map(|(rank, (id, date))| (rank, id, date));
    assert_eq!(seen, expected.collect::<Vec<_>>());

    let mut grouped = lexical("in 2024", 10);
    grouped.collapse = Some(CollapseSpec {
        column: "tier".into(),
        ..Default::default()
    });
    let grouped = answer(&coordinator, grouped).await;
    assert_eq!(ids(&grouped), [1]);
}
