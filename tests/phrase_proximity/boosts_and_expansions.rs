//! A phrase, term prefixes and synonym rules on every place a lexical query
//! stands: a Boolean clause, the leg of a hybrid search, and a boost, each
//! against the single leaf's documents and scores.

use pipestream_search::harness::TEST_MODEL;
use pipestream_search::pb::{
    BooleanQuery, BoostQuery, FusionMode, HybridLegOptions, HybridSearchRequest, QueryResponse,
    SynonymRule, TermPrefix,
};
use pipestream_search::synonyms::SynonymTable;

use super::boolean_clauses::{documents, holds, select, tokens};
use super::hybrid_legs::{
    assert_refused, composite, coordinator, dense_leg, expected, hybrid, leaf, lexical_signals,
    query_vector, ranking, strategies, vector_fleet, vector_node, EXHAUSTIVE,
};
use super::*;
use common::faulty_node::{serve_faulty, Faults};

/// Which documents a query matches.
type Matches = Box<dyn Fn(usize) -> bool>;

fn prefix(prefix: &str) -> Vec<TermPrefix> {
    vec![TermPrefix {
        prefix: prefix.into(),
        ..Default::default()
    }]
}

fn rule(from: &str, to: &str) -> Vec<SynonymRule> {
    vec![SynonymRule {
        terms: vec![from.into()],
        to: vec![to.into()],
    }]
}

fn words(text: &str) -> LexicalQuery {
    LexicalQuery {
        phrase: None,
        ..leaf(text, 0)
    }
}

fn starts(doc: usize, prefix: &str) -> bool {
    tokens(doc).iter().any(|token| token.starts_with(prefix))
}

/// Queries that ask for more than their text's terms, with the documents
/// that match them, read off the corpus.
fn queries() -> Vec<(&'static str, LexicalQuery, Matches)> {
    vec![
        (
            "phrase",
            leaf("new york", 1),
            Box::new(|doc| holds(doc, "new york", 1)),
        ),
        (
            "phrase and prefix",
            LexicalQuery {
                prefixes: prefix("cit"),
                ..leaf("new york", 1)
            },
            Box::new(|doc| holds(doc, "new york", 1)),
        ),
        (
            "pair and prefix",
            LexicalQuery {
                prefixes: prefix("jers"),
                ..leaf("new york", 0)
            },
            Box::new(|doc| holds(doc, "new york", 0)),
        ),
        (
            "pair and rule",
            LexicalQuery {
                synonyms: rule("york", "city"),
                ..leaf("new york", 0)
            },
            Box::new(|doc| holds(doc, "new york", 0)),
        ),
        (
            "prefix alone",
            LexicalQuery {
                prefixes: prefix("piz"),
                ..words("")
            },
            Box::new(|doc| starts(doc, "piz")),
        ),
        (
            "word and prefix",
            LexicalQuery {
                prefixes: prefix("gre"),
                ..words("dog")
            },
            Box::new(|doc| holds(doc, "dog", 0) || starts(doc, "gre")),
        ),
        (
            "word and rule",
            LexicalQuery {
                synonyms: rule("city", "stand"),
                ..words("city")
            },
            Box::new(|doc| holds(doc, "city", 0) || holds(doc, "stand", 0)),
        ),
        (
            "prefix of nothing",
            LexicalQuery {
                prefixes: prefix("zebra"),
                ..words("")
            },
            Box::new(|_| false),
        ),
    ]
}

fn search(lexical: LexicalQuery) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: "lexical".into(),
            query: Some(search_query::Query::Lexical(lexical)),
        })),
    }
}

async fn ask(
    coordinator: &CoordinatorServiceImpl,
    selection: SelectionQuery,
    boosts: Vec<BoostQuery>,
) -> Result<QueryResponse, tonic::Status> {
    let request = QueryRequest {
        k: CORPUS.len() as u32,
        selection: Some(selection),
        boosts,
        ..Default::default()
    };
    SearchService::query(coordinator, Request::new(request))
        .await
        .map(|response| response.into_inner())
}

/// The single leaf's hits, best first, checked against the corpus.
async fn single_leaf(
    coordinator: &CoordinatorServiceImpl,
    query: &LexicalQuery,
    matches: &Matches,
    case: &str,
) -> (Vec<(u64, f64)>, QueryResponse) {
    let answer = ask(coordinator, search(query.clone()), Vec::new()).await;
    let answer = answer.unwrap_or_else(|refused| panic!("{case}: {refused}"));
    let hits = ranking(&answer);
    let mut found: Vec<u64> = hits.iter().map(|hit| hit.0).collect();
    found.sort_unstable();
    assert_eq!(found, documents(matches), "{case}");
    let hits = hits.iter().map(|hit| (hit.0, f64::from(hit.1)));
    (hits.collect(), answer)
}

fn assert_reports_alike(answer: &QueryResponse, leaf: &QueryResponse, case: &str) {
    assert_eq!(answer.prefix_expansions, leaf.prefix_expansions, "{case}");
    assert_eq!(answer.synonym_expansions, leaf.synonym_expansions, "{case}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prefixes_and_rules_score_alike_on_a_clause_and_on_every_hybrid_leg() {
    let fleet = vector_fleet().await;
    let all = CORPUS.len() as u32;
    for (place, coordinator) in &fleet.coordinators {
        let dense = dense_leg(coordinator).await;
        for (name, query, matches) in queries() {
            let case = format!("{name} on {place}");
            let (leg, alone) = single_leaf(coordinator, &query, &matches, &case).await;
            assert_eq!(alone.prefix_expansions.len(), query.prefixes.len());
            assert_eq!(alone.synonym_expansions.len(), query.synonyms.len());

            let clause = select(BooleanQuery {
                must: vec![search(query.clone())],
                ..Default::default()
            });
            let boolean = ask(coordinator, clause, Vec::new()).await.unwrap();
            assert_eq!(ranking(&boolean), ranking(&alone), "{case}");
            assert_reports_alike(&boolean, &alone, &case);

            let mut by_doc = leg.clone();
            by_doc.sort_by_key(|hit| hit.0);
            for (strategy_name, strategy) in strategies() {
                let case = format!("{strategy_name}: {case}");
                let fused = hybrid(coordinator, strategy, query.clone(), all).await;
                let fused = fused.unwrap_or_else(|refused| panic!("{case}: {refused}"));
                assert_eq!(lexical_signals(&fused), by_doc, "{case}");
                if let Some(expected) = expected(strategy_name, &dense, &leg) {
                    assert_eq!(ranking(&fused), expected, "{case}");
                }
                assert_reports_alike(&fused, &alone, &case);
            }
        }
    }
    fleet.stop();
}

/// An added term is part of the score, on the pair a bigram column would
/// have answered as one term too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prefix_beside_a_pair_raises_the_documents_that_hold_it() {
    let fleet = vector_fleet().await;
    let (_, coordinator) = &fleet.coordinators[0];
    let plain = leaf("new york", 1);
    let prefixed = LexicalQuery {
        prefixes: prefix("jers"),
        ..leaf("new york", 0)
    };
    let plain = ask(coordinator, search(plain), Vec::new()).await.unwrap();
    let prefixed = ask(coordinator, search(prefixed), Vec::new())
        .await
        .unwrap();
    // Document 3 is the one with "jersey"; the others score their pair.
    for (doc, score) in ranking(&prefixed) {
        let before = ranking(&plain).iter().find(|hit| hit.0 == doc).unwrap().1;
        assert_eq!(score > before, doc == 3, "document {doc}");
        assert!(score >= before, "document {doc}");
    }
    fleet.stop();
}

fn boost(query: LexicalQuery) -> BoostQuery {
    BoostQuery {
        query: Some(SearchQuery {
            id: "boost".into(),
            query: Some(search_query::Query::Lexical(query)),
        }),
        base_weight: 0.5,
        boost_weight: 2.0,
        ..Default::default()
    }
}

/// `base` reordered by the boost over the candidates it scores.
fn boosted(base: &[(u64, f32)], boost: &[(u64, f64)]) -> Vec<(u64, f32)> {
    let key = |hit: &(u64, f32)| {
        let score = boost.iter().find(|scored| scored.0 == hit.0);
        0.5 * f64::from(hit.1) + 2.0 * score.map_or(0.0, |scored| scored.1)
    };
    let mut order = base.to_vec();
    order.sort_by(|a, b| key(b).total_cmp(&key(a)).then(a.0.cmp(&b.0)));
    order
}

/// The boost's signals, by document.
fn boost_signals(answer: &QueryResponse) -> Vec<(u64, f64)> {
    let mut signals = Vec::new();
    for hit in &answer.hits {
        let signal = hit.signals.iter().find(|signal| signal.id == "boost");
        assert_eq!(hit.matched.contains(&"boost".into()), signal.is_some());
        signals.extend(signal.map(|signal| (hit.doc_id, f64::from(signal.score))));
    }
    signals.sort_by_key(|signal| signal.0);
    signals
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_boost_scores_the_pool_as_the_single_leaf_would_and_admits_nothing() {
    let fleet = vector_fleet().await;
    let base = words("york");
    let (_, rrf) = strategies()[0].clone();
    let fused = SelectionQuery {
        node: Some(selection_query::Node::Composite(composite(
            rrf,
            base.clone(),
        ))),
    };
    let selections = [
        (
            "dense",
            common::dense_selection("dense", query_vector(), EXHAUSTIVE, 0),
        ),
        ("lexical", search(base.clone())),
        ("composite", fused),
        (
            "boolean",
            select(BooleanQuery {
                must: vec![search(base)],
                ..Default::default()
            }),
        ),
    ];
    for (place, coordinator) in &fleet.coordinators {
        for (name, query, matches) in queries() {
            let case = format!("{name} on {place}");
            let (leg, alone) = single_leaf(coordinator, &query, &matches, &case).await;
            for (shape, selection) in &selections {
                let case = format!("{case} over {shape}");
                let base = ask(coordinator, selection.clone(), Vec::new()).await;
                let base = ranking(&base.unwrap());
                // A selection with a lexical leaf lends the boost its analysis.
                let inherits = matches!(*shape, "lexical" | "composite");
                let query = LexicalQuery {
                    analysis: query.analysis.clone().filter(|_| !inherits),
                    ..query.clone()
                };
                let answer = ask(coordinator, selection.clone(), vec![boost(query)]).await;
                let answer = answer.unwrap_or_else(|refused| panic!("{case}: {refused}"));
                assert_eq!(ranking(&answer), boosted(&base, &leg), "{case}");
                let mut held: Vec<(u64, f64)> = leg
                    .iter()
                    .filter(|scored| base.iter().any(|hit| hit.0 == scored.0))
                    .copied()
                    .collect();
                held.sort_by_key(|hit| hit.0);
                assert_eq!(boost_signals(&answer), held, "{case}");
                assert_reports_alike(&answer, &alone, &case);
            }
        }
    }
    fleet.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hybrid_search_takes_a_prefix_without_a_text() {
    let fleet = vector_fleet().await;
    let (_, coordinator) = &fleet.coordinators[0];
    let mut legs = HybridLegOptions::default();
    legs.set_fusion_mode(FusionMode::GlobalRank);
    let request = |prefixes| HybridSearchRequest {
        vector: query_vector(),
        k: CORPUS.len() as u32,
        analysis: Some(body_spec()),
        legs: Some(legs),
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        prefixes,
        ..Default::default()
    };
    let answer =
        SearchService::hybrid_search(coordinator, Request::new(request(prefix("piz")))).await;
    let answer = answer.unwrap().into_inner();
    let mut held: Vec<u64> = answer
        .hits
        .iter()
        .filter(|hit| hit.bm25_rank.is_some())
        .map(|hit| hit.doc_id)
        .collect();
    held.sort_unstable();
    assert_eq!(held, documents(|doc| starts(doc, "piz")));
    assert_eq!(answer.prefix_expansions[0].terms, ["pizza"]);
    let refused = SearchService::hybrid_search(coordinator, Request::new(request(Vec::new())));
    assert_refused(refused.await, "query text or a term prefix");
    fleet.stop();
}

/// A clause of plain text gets nothing from the server's synonym table, so
/// neither does one that carries a prefix or a rule: what a caller adds to
/// a clause brings in that and no more. The single leaf and a clause with a
/// phrase get the table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prefix_or_a_rule_on_a_clause_does_not_bring_in_the_servers_synonyms() {
    let (node, handle) = start_empty_node(proximity_config(0, NATIVE_ANALYSIS_BACKEND)).await;
    ingest_pairs(&node, &CORPUS, Some(body_spec())).await;
    let table = [rule("dog", "pizza"), rule("york", "city")].concat();
    let coordinator =
        coordinator(vec![node]).with_synonyms(SynonymTable::from_rules(table).unwrap());
    let plain = words("dog");
    let prefixed = LexicalQuery {
        prefixes: prefix("gre"),
        ..plain.clone()
    };
    let ruled = LexicalQuery {
        synonyms: rule("dog", "order"),
        ..plain.clone()
    };
    let dog = |doc| holds(doc, "dog", 0);
    let cases: [(&str, LexicalQuery, Matches, &[&str]); 4] = [
        ("plain", plain, Box::new(dog), &[]),
        (
            "prefix",
            prefixed.clone(),
            Box::new(move |doc| dog(doc) || starts(doc, "gre")),
            &[],
        ),
        (
            "rule",
            ruled,
            Box::new(move |doc| dog(doc) || holds(doc, "order", 0)),
            &["order"],
        ),
        (
            "phrase",
            leaf("new york", 1),
            Box::new(|doc| holds(doc, "new york", 1)),
            &["citi"],
        ),
    ];
    let added = |answer: &QueryResponse| {
        let expansions = answer.synonym_expansions.iter();
        Vec::from_iter(expansions.flat_map(|expansion| expansion.terms.clone()))
    };
    for (case, query, matches, terms) in cases {
        let clause = select(BooleanQuery {
            must: vec![search(query)],
            ..Default::default()
        });
        let answer = ask(&coordinator, clause, Vec::new()).await.unwrap();
        let mut found = Vec::from_iter(ranking(&answer).iter().map(|hit| hit.0));
        found.sort_unstable();
        assert_eq!(found, documents(&matches), "{case}");
        assert_eq!(added(&answer), terms, "{case}");
    }
    let alone = ask(&coordinator, search(prefixed), Vec::new()).await;
    assert_eq!(added(&alone.unwrap()), ["pizza"], "the single leaf");
    handle.abort();
}

/// Bigrams alone answer a pair, and have nowhere to score an added term:
/// the query is refused, not answered without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expansion_beside_a_pair_needs_positions() {
    let mut config = proximity_config(0, NATIVE_ANALYSIS_BACKEND);
    config.position_fields.clear();
    let (node, handle) = start_empty_node(config).await;
    ingest_pairs(&node, &CORPUS, Some(body_spec())).await;
    let coordinator = coordinator(vec![node]);
    let pair = leaf("new york", 0);
    let served = ask(&coordinator, search(pair.clone()), Vec::new()).await;
    assert_eq!(served.unwrap().hits.len(), 3);
    let prefixed = LexicalQuery {
        prefixes: prefix("cit"),
        ..pair.clone()
    };
    let ruled = LexicalQuery {
        synonyms: rule("york", "city"),
        ..pair
    };
    for query in [prefixed, ruled] {
        for selection in [
            search(query.clone()),
            select(BooleanQuery {
                must: vec![search(query.clone())],
                ..Default::default()
            }),
        ] {
            let refused = ask(&coordinator, selection, Vec::new()).await;
            assert_refused(refused, "every shard");
        }
    }
    handle.abort();
}

/// A boost and the leg of a hybrid search get nothing from the server's
/// synonym table either: a coordinator that has one answers as one that has
/// none, whether the query is a plain text or carries a prefix or a rule.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_servers_synonyms_reach_no_boost_and_no_hybrid_leg() {
    let config = proximity_config(0, NATIVE_ANALYSIS_BACKEND);
    let (node, handle) = vector_node(0..CORPUS.len(), config).await;
    let table = [rule("dog", "pizza"), rule("york", "city")].concat();
    let without = coordinator(vec![node]);
    let with = without
        .clone()
        .with_synonyms(SynonymTable::from_rules(table).unwrap());
    let plain = words("dog");
    let queries = [
        ("plain", plain.clone()),
        (
            "prefix",
            LexicalQuery {
                prefixes: prefix("gre"),
                ..plain.clone()
            },
        ),
        (
            "rule",
            LexicalQuery {
                synonyms: rule("dog", "order"),
                ..plain.clone()
            },
        ),
    ];
    let alone = ask(&with, search(plain), Vec::new()).await.unwrap();
    assert_eq!(alone.synonym_expansions[0].terms, ["pizza"], "the table");
    let dense = common::dense_selection("dense", query_vector(), EXHAUSTIVE, 0);
    for (name, query) in queries {
        let mut answers = Vec::new();
        for coordinator in [&without, &with] {
            let boost = vec![boost(query.clone())];
            let answer = ask(coordinator, dense.clone(), boost).await.unwrap();
            assert!(!boost_signals(&answer).is_empty(), "{name}");
            let mut told = vec![("boost", boost_signals(&answer), answer)];
            for (strategy, scoring) in strategies() {
                let answer = hybrid(coordinator, scoring, query.clone(), 7).await;
                let answer = answer.unwrap();
                told.push((strategy, lexical_signals(&answer), answer));
            }
            answers.push(told);
        }
        for (want, got) in answers[0].iter().zip(&answers[1]) {
            let case = format!("{name}, {}", want.0);
            assert_eq!(got.1, want.1, "{case}");
            assert_eq!(ranking(&got.2), ranking(&want.2), "{case}");
            assert_reports_alike(&got.2, &want.2, &case);
        }
    }
    handle.abort();
}

/// The statistics a boost's scores are made of are kept from search to
/// search, and a write between two searches replaces them. When a write
/// comes after the selection was ranked, the boost, the terms of its prefix
/// and its statistics are those of the version the search pinned, so the
/// answer is the one from before the write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_boost_is_scored_with_the_statistics_of_the_version_its_search_pinned() {
    let faults = Faults::default();
    let config = proximity_config(0, NATIVE_ANALYSIS_BACKEND);
    let (node, handle) = serve_faulty(NodeServiceImpl::new(None, config), faults.clone()).await;
    ingest_pairs(&node, &CORPUS, Some(body_spec())).await;
    let known = coordinator(vec![node.clone()]);
    let query = LexicalQuery {
        prefixes: prefix("gre"),
        ..words("city")
    };
    let scores = |answer: QueryResponse| {
        let scores = ranking(&answer).into_iter();
        Vec::from_iter(scores.map(|(doc, score)| (doc, f64::from(score))))
    };
    let before = ask(&known, search(query.clone()), Vec::new()).await;
    let before = scores(before.unwrap());

    let written = [("a great city by a great river", ""), ("city", "")];
    ingest_pairs(&node, &written, Some(body_spec())).await;
    let fresh = coordinator(vec![node.clone()]);
    let after = ask(&fresh, search(query.clone()), Vec::new()).await;
    let after = scores(after.unwrap());
    let york = search(words("york"));
    let base = ask(&fresh, york.clone(), Vec::new()).await.unwrap();
    let base = ranking(&base);
    let of_the_base = |leg: &[(u64, f64)]| {
        let held = leg.iter().filter(|hit| base.iter().any(|b| b.0 == hit.0));
        let mut held = Vec::from_iter(held.copied());
        held.sort_by_key(|hit| hit.0);
        held
    };
    assert_ne!(of_the_base(&before), of_the_base(&after));

    // The selection's analysis is lent to the boost, which states none.
    let boost = vec![boost(LexicalQuery {
        analysis: None,
        ..query
    })];
    let answer = ask(&known, york.clone(), boost.clone()).await.unwrap();
    assert_eq!(boost_signals(&answer), of_the_base(&after));
    assert_eq!(ranking(&answer), boosted(&base, &of_the_base(&after)));

    let late = async move {
        ingest_pairs(&node, &[("new york city", "")], Some(body_spec())).await;
    };
    faults.change_after("Bm25Rescore", 0, late);
    let asked = faults.calls("Bm25Rescore");
    let beside = ask(&known, york.clone(), boost.clone()).await.unwrap();
    assert!(faults.changed());
    let asked = faults.calls("Bm25Rescore") - asked;
    assert_eq!(asked, 1, "it is scored once, at the version pinned");
    assert_eq!(boost_signals(&beside), boost_signals(&answer));
    assert_eq!(ranking(&beside), ranking(&answer));
    let next = ask(&known, york, boost).await.unwrap();
    assert_ne!(ranking(&next), ranking(&answer), "the write is seen next");
    handle.abort();
}
