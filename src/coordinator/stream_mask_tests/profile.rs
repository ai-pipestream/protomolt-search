//! The Query profile's shard counts come from the run: `shard_pruning`
//! changes after the request is planned, right before or right after
//! its fan-out reads the skip mask, and the profile still names the
//! shards that reading skipped.

use super::*;
use crate::pb::search_service_server::SearchService;
use crate::pb::{
    search_query, selection_query, selection_score_strategy, CompositeSearchStrategy,
    DecomposedScore, DenseQuery, FilterQuery, LexicalQuery, QueryRequest, SearchQuery,
    SelectionOperator, SelectionQuery, SelectionScoreStrategy,
};

fn search(id: &str, query: search_query::Query) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: id.into(),
            query: Some(query),
        })),
    }
}

fn dense() -> SelectionQuery {
    search(
        "dense",
        search_query::Query::Dense(DenseQuery {
            vector: vec![0.25; DIM],
            execution_mode: crate::pb::DenseExecutionMode::Exhaustive as i32,
            ..Default::default()
        }),
    )
}

/// The dense leaf and a lexical leaf, fused by the decomposed strategy.
fn decomposed() -> SelectionQuery {
    let lexical = search(
        "lexical",
        search_query::Query::Lexical(LexicalQuery {
            text: "word".into(),
            analysis: Some(crate::analyzer::body_spec()),
            ..Default::default()
        }),
    );
    SelectionQuery {
        node: Some(selection_query::Node::Composite(CompositeSearchStrategy {
            operator: SelectionOperator::Or as i32,
            clauses: vec![dense(), lexical],
            scoring: Some(SelectionScoreStrategy {
                strategy: Some(selection_score_strategy::Strategy::Decomposed(
                    DecomposedScore::default(),
                )),
            }),
        })),
    }
}

/// `selection` under `filter`, with the profile asked for.
fn profiled(request_id: &str, filter: Filter, selection: SelectionQuery) -> QueryRequest {
    let filter = SelectionQuery {
        node: Some(selection_query::Node::Filter(FilterQuery {
            id: "filter".into(),
            predicate: Some(crate::pb::filter_query::Predicate::Cel(filter.cel.into())),
        })),
    };
    QueryRequest {
        request_id: request_id.into(),
        k: K,
        profile: true,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Composite(CompositeSearchStrategy {
                operator: SelectionOperator::And as i32,
                clauses: vec![filter, selection],
                scoring: None,
            })),
        }),
        ..Default::default()
    }
}

/// The streamed shapes, each of which reads its mask at the seam.
fn shapes() -> Vec<(&'static str, SelectionQuery)> {
    let mut shapes = vec![("dense", dense())];
    if cfg!(feature = "net") {
        shapes.push(("decomposed", decomposed()));
    }
    shapes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_profile_counts_the_shards_its_run_skipped() {
    for (shape, selection) in shapes() {
        for case in Case::over(&[RECENT]) {
            let coordinator = local(case.pruning);
            let id = case.id(&format!("profile-{shape}"));
            case.flip(&coordinator, &id);
            let request = profiled(&id, case.filter, selection.clone());
            let response = SearchService::query(&coordinator, Request::new(request))
                .await
                .unwrap_or_else(|e| panic!("{id}: {e}"))
                .into_inner();
            assert_eq!(opened(&id), case.kept(), "{id}: opened");
            let profile = response.profile.expect("profile requested");
            let skipped = case.kept().iter().filter(|&&kept| !kept).count() as u32;
            assert_eq!(
                (profile.shards_total, profile.shards_skipped),
                (2, skipped),
                "{id}: the profile names the shards the run skipped"
            );
            assert_eq!(response.hits.len(), 2, "{id}: hits");
        }
    }
}
