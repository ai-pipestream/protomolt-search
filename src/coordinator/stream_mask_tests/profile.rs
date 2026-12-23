//! The Query profile's shard counts come from the run: `shard_pruning`
//! changes after the request is planned, right before or right after
//! its fan-out reads the skip mask, and the profile still names the
//! shards that reading skipped.

use super::*;
use crate::pb::search_service_server::SearchService;
use crate::pb::{
    search_query, selection_query, selection_score_strategy, BlendScore, CascadeScore,
    CompositeSearchStrategy, DecomposedScore, DenseQuery, FilterQuery, LexicalQuery, QueryRequest,
    QuerySort, RrfScore, SearchQuery, SelectionOperator, SelectionQuery, SelectionScoreStrategy,
};

fn search(id: &str, query: search_query::Query) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: id.into(),
            query: Some(query),
        })),
    }
}

pub(super) fn dense() -> SelectionQuery {
    search(
        "dense",
        search_query::Query::Dense(DenseQuery {
            field: "vector".into(),
            embedding_model: crate::harness::TEST_MODEL.into(),
            vector: vec![0.25; DIM],
            execution_mode: crate::pb::DenseExecutionMode::Balanced as i32,
            ..Default::default()
        }),
    )
}

fn lexical() -> SelectionQuery {
    search(
        "lexical",
        search_query::Query::Lexical(LexicalQuery {
            text: "word".into(),
            analysis: Some(crate::analyzer::body_spec()),
            ..Default::default()
        }),
    )
}

/// The dense and lexical leaves under `strategy`.
pub(super) fn composite(strategy: selection_score_strategy::Strategy) -> SelectionQuery {
    let operator = if matches!(strategy, selection_score_strategy::Strategy::Cascade(_)) {
        SelectionOperator::Unspecified
    } else {
        SelectionOperator::Or
    };
    SelectionQuery {
        node: Some(selection_query::Node::Composite(CompositeSearchStrategy {
            operator: operator as i32,
            clauses: vec![dense(), lexical()],
            scoring: Some(SelectionScoreStrategy {
                strategy: Some(strategy),
            }),
        })),
    }
}

/// `selection` (none for a browse) under `filter`, profiled.
pub(super) fn profiled(
    request_id: &str,
    filter: Filter,
    selection: Option<SelectionQuery>,
) -> QueryRequest {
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
                clauses: std::iter::once(filter).chain(selection).collect(),
                scoring: None,
            })),
        }),
        ..Default::default()
    }
}

/// The profile's `(shards_total, shards_skipped)` for `request`, and the
/// shards its coverage counts as planned.
pub(super) async fn shard_counts(
    coordinator: &CoordinatorServiceImpl,
    request: QueryRequest,
) -> (u32, u32, u32) {
    let id = request.request_id.clone();
    let response = SearchService::query(coordinator, Request::new(request))
        .await
        .unwrap_or_else(|e| panic!("{id}: {e}"))
        .into_inner();
    assert_eq!(response.hits.len(), 2, "{id}: hits");
    let planned = response.coverage.expect("coverage").shards_planned;
    let profile = response.profile.expect("profile requested");
    (profile.shards_total, profile.shards_skipped, planned)
}

/// The shapes whose fan-out reads its mask at a seam keyed by the
/// request id: the streamed dense leaf and each composite strategy.
fn seamed() -> Vec<(&'static str, SelectionQuery)> {
    use selection_score_strategy::Strategy;
    let mut shapes = vec![
        ("dense", dense()),
        ("rrf", composite(Strategy::Rrf(RrfScore::default()))),
        (
            "blend",
            composite(Strategy::ScoreBlend(BlendScore::default())),
        ),
        (
            "cascade",
            composite(Strategy::Cascade(CascadeScore {
                gate_id: "dense".into(),
            })),
        ),
    ];
    if cfg!(feature = "net") {
        let decomposed = composite(Strategy::Decomposed(DecomposedScore::default()));
        shapes.push(("decomposed", decomposed));
    }
    shapes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_profile_counts_the_shards_its_run_skipped() {
    for (shape, selection) in seamed() {
        for case in Case::over(&[RECENT]) {
            let coordinator = local(case.pruning);
            let id = case.id(&format!("profile-{shape}"));
            case.flip(&coordinator, &id);
            let request = profiled(&id, case.filter, Some(selection.clone()));
            let counts = shard_counts(&coordinator, request).await;
            // Panics if the request never reached its seam.
            if let Some(opened) = open_hooks::opened(&id) {
                assert_eq!(opened, case.kept(), "{id}: opened");
            }
            let skipped = case.kept().iter().filter(|&&kept| !kept).count() as u32;
            assert_eq!(
                counts,
                (2, skipped, 2 - skipped),
                "{id}: the shards the run skipped"
            );
        }
    }
}

/// A unary vector fan-out that drops a pass asks again over the shards of
/// its one reading, though `shard_pruning` changed between the passes, and
/// the profile counts that reading's skips.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_pass_asks_again_by_the_one_reading() {
    use selection_score_strategy::Strategy;
    let cascade = composite(Strategy::Cascade(CascadeScore {
        gate_id: "dense".into(),
    }));
    for (shape, selection) in [("dense", dense()), ("cascade", cascade)] {
        for pruning in [false, true] {
            let case = Case {
                filter: RECENT,
                pruning,
                point: Point::AfterDroppedPass,
            };
            let coordinator = local(pruning).with_stream_search(false);
            let id = case.id(&format!("dropped-{shape}"));
            case.flip(&coordinator, &id);
            open_hooks::drop_first_pass(&id);
            let request = profiled(&id, case.filter, Some(selection.clone()));
            let counts = shard_counts(&coordinator, request).await;
            // Panics unless a pass was dropped and the flip ran after it.
            assert_eq!(opened(&id), case.kept(), "{id}: the first pass");
            let skipped = case.kept().iter().filter(|&&kept| !kept).count() as u32;
            assert_eq!(
                counts,
                (2, skipped, 2 - skipped),
                "{id}: the shards the run skipped"
            );
        }
    }
}

/// The routes with no request id to key a seam on report the skips of
/// the pruning setting they ran under.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_unkeyed_routes_count_the_shards_their_fan_out_skipped() {
    let sorted = |mut request: QueryRequest| {
        request.sort = vec![QuerySort {
            column: "year".into(),
            ..Default::default()
        }];
        request
    };
    for pruning in [false, true] {
        let coordinator = local(pruning);
        let requests = [
            profiled("lexical", RECENT, Some(lexical())),
            sorted(profiled("sorted", RECENT, Some(lexical()))),
            profiled("browse", RECENT, None),
        ];
        for request in requests {
            let id = format!("{} pruning={pruning}", request.request_id);
            let counts = shard_counts(&coordinator, request).await;
            let skipped = u32::from(pruning);
            assert_eq!(counts, (2, skipped, 2 - skipped), "{id}");
        }
    }
}
