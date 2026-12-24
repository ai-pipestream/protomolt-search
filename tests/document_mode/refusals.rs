//! Document-mode requests that are refused by name, never reinterpreted.

use super::*;
use pipestream_search::pb::{
    selection_query, selection_score_strategy, BoostQuery, CompositeSearchStrategy,
    QueryStreamRequest, RrfScore, SelectionOperator, SelectionScoreStrategy,
};

/// A document-mode request over the dense leaf.
fn base(fleet: &Fleet, document: (Option<CollapseSpec>, DocumentMode)) -> QueryRequest {
    QueryRequest {
        k: 2,
        selection: Some(dense_leaf(&fleet.qvec)),
        collapse: document.0,
        document: Some(document.1),
        ..Default::default()
    }
}

fn with_document(
    column: &str,
    inner_hits: u32,
    mode: DocumentMode,
) -> (Option<CollapseSpec>, DocumentMode) {
    let collapse = CollapseSpec {
        column: column.into(),
        map_key: None,
        inner_hits,
    };
    (Some(collapse), mode)
}

fn mode(max_chunks: u32, order: DocumentChunkOrder) -> DocumentMode {
    DocumentMode {
        max_chunks_per_document: max_chunks,
        chunk_order: order as i32,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn malformed_document_modes_are_refused() {
    let fleet = start_fleet().await;
    let score = DocumentChunkOrder::Score;
    for (collapse, needle) in [
        (
            with_document("parent_id", 0, mode(0, score)),
            "max_chunks_per_document is required",
        ),
        (
            with_document("parent_id", 0, mode(4, DocumentChunkOrder::Unspecified)),
            "chunk_order is required",
        ),
        (
            with_document("parent_id", 3, mode(4, score)),
            "leave collapse.inner_hits",
        ),
        (
            with_document("group_id", 0, mode(4, score)),
            "collapses by parent_id",
        ),
        (
            with_document("parent_id", 0, mode(u32::MAX, score)),
            "above the coordinator's max_k",
        ),
        ((None, mode(4, score)), "rides a parent collapse"),
    ] {
        expect_refusal(
            query(&fleet.coordinator, base(&fleet, collapse)).await,
            Code::InvalidArgument,
            needle,
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parts_a_chunk_outside_the_pool_cannot_carry_are_refused() {
    let fleet = start_fleet().await;
    let collapse = with_document("parent_id", 0, mode(8, DocumentChunkOrder::Score));
    let mut explained = base(&fleet, collapse.clone());
    explained.explain = true;
    expect_refusal(
        query(&fleet.coordinator, explained).await,
        Code::InvalidArgument,
        "does not combine with explain",
    );
    let mut boosted = base(&fleet, collapse.clone());
    boosted.boosts = vec![BoostQuery {
        query: Some(SearchQuery {
            id: "b".into(),
            query: Some(search_query::Query::Lexical(LexicalQuery {
                text: "zebra".into(),
                ..Default::default()
            })),
        }),
        ..Default::default()
    }];
    expect_refusal(
        query(&fleet.coordinator, boosted).await,
        Code::InvalidArgument,
        "does not combine with a boost",
    );
    let mut hybrid = base(&fleet, collapse.clone());
    hybrid.selection = Some(SelectionQuery {
        node: Some(selection_query::Node::Composite(CompositeSearchStrategy {
            operator: SelectionOperator::Or as i32,
            clauses: vec![dense_leaf(&fleet.qvec), lexical_leaf("zebra")],
            scoring: Some(SelectionScoreStrategy {
                strategy: Some(selection_score_strategy::Strategy::Rrf(RrfScore::default())),
            }),
        })),
    });
    expect_refusal(
        query(&fleet.coordinator, hybrid).await,
        Code::InvalidArgument,
        "a hybrid selection is refused",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn query_stream_refuses_document_mode() {
    let fleet = start_fleet().await;
    let request = QueryStreamRequest {
        query: Some(base(
            &fleet,
            with_document("parent_id", 0, mode(8, DocumentChunkOrder::Score)),
        )),
        ..Default::default()
    };
    let status = fleet
        .coordinator
        .query_stream(Request::new(request))
        .await
        .err()
        .expect("refused before the stream opens");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(status.message().contains("unary Query route"), "{status:?}");
}
