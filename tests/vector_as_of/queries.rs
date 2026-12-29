//! `Query` with texts, facets, a column order and boosts while a shard is
//! written to.

use super::hybrid::cold;
use super::*;

fn search(query: search_query::Query) -> SelectionQuery {
    let id = match &query {
        search_query::Query::Lexical(_) => "t",
        search_query::Query::Dense(_) => "v",
    };
    SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: id.into(),
            query: Some(query),
        })),
    }
}

fn lexical(text: &str) -> LexicalQuery {
    LexicalQuery {
        text: text.into(),
        analysis: Some(body_spec()),
        ..Default::default()
    }
}

fn words(text: &str) -> SelectionQuery {
    search(search_query::Query::Lexical(lexical(text)))
}

fn vectors() -> SelectionQuery {
    dense(
        DenseExecutionMode::Exhaustive,
        DensePrecisionRequest::Quantized,
    )
}

fn red() -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Filter(FilterQuery {
            id: "red".into(),
            predicate: Some(filter_query::Predicate::Cel("color == 'red'".into())),
        })),
    }
}

fn both(strategy: selection_score_strategy::Strategy) -> SelectionQuery {
    let operator = match strategy {
        selection_score_strategy::Strategy::Cascade(_) => SelectionOperator::Unspecified,
        _ => SelectionOperator::Or,
    };
    SelectionQuery {
        node: Some(selection_query::Node::Composite(CompositeSearchStrategy {
            operator: operator as i32,
            clauses: vec![vectors(), words("row 5")],
            scoring: Some(SelectionScoreStrategy {
                strategy: Some(strategy),
            }),
        })),
    }
}

/// Counts by color, and a sum, a histogram and percentiles over `size`.
fn facets() -> Option<AggregateRequest> {
    Some(AggregateRequest {
        aggregations: vec![Aggregation {
            name: "sum".into(),
            expression: "size".into(),
            op: AggregateOp::Sum as i32,
            ..Default::default()
        }],
        group_by: "color".into(),
        percentiles: vec![PercentileSpec {
            name: "middle".into(),
            expression: "size".into(),
            percentiles: vec![0.5, 0.9],
        }],
        ..Default::default()
    })
}

fn by_size() -> Vec<QuerySort> {
    vec![QuerySort {
        column: "size".into(),
        descending: true,
        ..Default::default()
    }]
}

fn boost(selection: SelectionQuery, own_analysis: bool) -> Vec<BoostQuery> {
    let Some(selection_query::Node::Search(mut query)) = selection.node else {
        panic!("a boost is one search");
    };
    query.id = "boost".into();
    // Its words are read as the selection's text is, where that has one.
    match query.query.as_mut().expect("a query") {
        search_query::Query::Lexical(lexical) => lexical.analysis = own_analysis.then(body_spec),
        // It scores a pool in the one way there is.
        search_query::Query::Dense(dense) => (dense.execution_mode, dense.precision) = (0, 0),
    }
    vec![BoostQuery {
        query: Some(query),
        boost_weight: 3.0,
        ..Default::default()
    }]
}

fn of(selection: SelectionQuery) -> QueryRequest {
    QueryRequest {
        k: K,
        selection_k: 20,
        selection: Some(selection),
        ..Default::default()
    }
}

pub(super) fn of_text() -> Vec<(&'static str, QueryRequest)> {
    let phrase = LexicalQuery {
        phrase: Some(PhraseMatch { slop: 0 }),
        // Every write adds a row that has it.
        ..lexical("row 1")
    };
    let phrase = search(search_query::Query::Lexical(phrase));
    let with = |change: fn(&mut QueryRequest)| {
        let mut request = of(words("row 5"));
        change(&mut request);
        request
    };
    vec![
        ("text", with(|request| request.selection_k = 0)),
        ("text, filtered", {
            let mut request = of(filtered(words("row 5")));
            request.selection_k = 0;
            request
        }),
        ("text, facets", with(|request| request.aggregate = facets())),
        (
            "text, by column",
            with(|request| {
                request.sort = by_size();
                request.selection_k = 0;
            }),
        ),
        (
            "text, boosted by text",
            with(|request| request.boosts = boost(words("7"), false)),
        ),
        (
            "text, boosted by a vector",
            with(|request| request.boosts = boost(vectors(), false)),
        ),
        (
            "text, with values and facets",
            with(|request| {
                request.aggregate = facets();
                request.projections = vec![NamedProjection {
                    name: "size".into(),
                    expression: "size".into(),
                }];
            }),
        ),
        ("a phrase, boosted", {
            let mut request = of(phrase);
            request.boosts = boost(words("1"), false);
            request
        }),
    ]
}

pub(super) fn of_vectors_and_filters() -> Vec<(&'static str, QueryRequest)> {
    use selection_score_strategy::Strategy;
    let ranks = both(Strategy::Rrf(RrfScore::default()));
    let cascade = both(Strategy::Cascade(CascadeScore {
        gate_id: "v".into(),
    }));
    let faceted = |selection| QueryRequest {
        aggregate: facets(),
        ..of(selection)
    };
    let is_vectors = |selection: &SelectionQuery| *selection == vectors();
    let boosted = |selection, by| QueryRequest {
        boosts: boost(by, is_vectors(&selection)),
        ..of(selection)
    };
    vec![
        ("vectors, facets", faceted(filtered(vectors()))),
        ("vectors, boosted", boosted(vectors(), words("row 7"))),
        ("ranks, facets", faceted(ranks.clone())),
        ("ranks, boosted by text", boosted(ranks.clone(), words("7"))),
        ("ranks, boosted by a vector", boosted(ranks, vectors())),
        ("blend", of(both(Strategy::ScoreBlend(Default::default())))),
        (
            "decomposed",
            faceted(both(Strategy::Decomposed(Default::default()))),
        ),
        ("cascade", boosted(cascade, words("7"))),
        (
            "a filter by column, facets",
            QueryRequest {
                sort: by_size(),
                // Every row: a round of percentiles takes many calls.
                k: 200,
                selection_k: 0,
                ..faceted(red())
            },
        ),
    ]
}

/// All of an answer but the cursor, which names the versions read.
pub(super) async fn answer(
    coordinator: &CoordinatorServiceImpl,
    query: &QueryRequest,
) -> Result<QueryResponse, Status> {
    let query = QueryRequest {
        request_id: "q".into(),
        ..query.clone()
    };
    let answer = coordinator.query(Request::new(query)).await?;
    Ok(QueryResponse {
        next_cursor: String::new(),
        ..answer.into_inner()
    })
}

/// Each query is asked again for every call shard 0 gets after its first, with
/// the shard written to right before that call: once of a coordinator that has
/// cached nothing, once of one whose statistics are of the version it pins, and
/// once of one that another query gives those of the new version meanwhile.
async fn check(queries: Vec<(&'static str, QueryRequest)>) {
    for (what, query) in queries {
        for cached in ["nothing", "the version", "a newer version"] {
            let fleet = fleet().await;
            for passed in 1.. {
                let case = format!("{what}, cached {cached}, a write before call {passed}");
                let coordinator = cold(&fleet, passed % 2 == 0);
                let expected = answer(&coordinator, &query).await.expect(&case);
                let gone = expected.hits.iter().find(|hit| hit.doc_id < 1000);
                let gone = gone
                    .unwrap_or_else(|| panic!("{case}: no row of shard 0"))
                    .doc_id;
                let asked = match cached {
                    "the version" => coordinator,
                    _ => cold(&fleet, passed % 2 == 0),
                };
                let write = overtake(fleet.nodes[0].clone(), gone);
                let (other, same) = (asked.clone(), query.clone());
                fleet.faults[0].change_after_any(passed, async move {
                    write.await;
                    if cached == "a newer version" {
                        answer(&other, &same).await.unwrap();
                    }
                });
                let read = answer(&asked, &query).await;
                if !fleet.faults[0].changed() {
                    assert!(passed > 2, "{case}: the shard got too few calls");
                    break;
                }
                let read = read.expect(&case);
                let now = answer(&asked, &query).await.unwrap();
                // A plan of vectors asks for the backend beside the version,
                // so the version may be named after the second call's write.
                let whole = read == expected || passed == 1 && read == now;
                assert!(
                    whole,
                    "{case}: {read:?}\nbefore {expected:?}\nafter {now:?}"
                );
                assert_ne!(now, expected, "{case}: the write is seen afterwards");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_do_not_refuse_or_change_a_text_query() {
    check(of_text()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_do_not_refuse_or_change_a_query_with_facets_or_boosts() {
    check(of_vectors_and_filters()).await;
}

/// These name no version before their first call as a `Query` does, so they
/// pin one for themselves: a boost and a percentile are read apart from the
/// rows they belong to.
#[tokio::test(flavor = "multi_thread")]
async fn a_boosted_hybrid_and_an_aggregation_read_one_version() {
    let hybrids = [
        FusionMode::GlobalRank,
        FusionMode::Decomposed,
        FusionMode::Cascade,
    ];
    for mode in hybrids.map(Some).into_iter().chain([None]) {
        let fleet = fleet().await;
        for passed in 1.. {
            let case = format!("{mode:?}, a write before call {passed}");
            let read = async || {
                let coordinator = cold(&fleet, passed % 2 == 0);
                let Some(mode) = mode else {
                    let folds = coordinator.aggregate(Request::new(facets().unwrap()));
                    let folds = folds.await?.into_inner();
                    return Ok((format!("{folds:?}"), passed as u64));
                };
                let search = HybridSearchRequest {
                    boost: Some(BoostRescore {
                        text: "1".into(),
                        boost_weight: 3.0,
                        ..Default::default()
                    }),
                    ..super::hybrid::hybrid(mode)
                };
                let hits = super::hybrid::ask(&coordinator, &search).await?;
                let best = hits.iter().map(|hit| hit.0).find(|row| *row < 1000);
                Ok::<_, Status>((format!("{hits:?}"), best.expect(&case)))
            };
            let before = read().await.expect(&case);
            let write = overtake(fleet.nodes[0].clone(), before.1);
            fleet.faults[0].change_after_any(passed, write);
            let answer = read().await;
            if !fleet.faults[0].changed() {
                assert!(passed > 2, "{case}: the shard got too few calls");
                break;
            }
            let after = read().await.unwrap();
            assert_ne!(after, before, "{case}");
            let answer = answer.expect(&case);
            // Hybrid searches ask for the vector backend before they pin.
            let whole = answer == before || mode.is_some() && passed <= 2 && answer == after;
            assert!(
                whole,
                "{case}: {answer:?}\nbefore {before:?}\nafter {after:?}"
            );
        }
    }
}
