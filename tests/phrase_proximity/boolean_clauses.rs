//! A phrase on the lexical clauses of a `BooleanQuery`, in every clause
//! list, against the token positions of the corpus read by hand.

use std::sync::atomic::{AtomicU32, Ordering};

use pipestream_search::pb::{BooleanQuery, QueryResponse};

use super::*;

/// Every document's tokens at the ordinals `body_spec` gives them: the soft
/// hyphen of document 2 is a token of no text.
fn tokens(doc: usize) -> Vec<String> {
    let words = CORPUS[doc].0.split_whitespace();
    words
        .map(|word| word.replace('\u{AD}', "").to_lowercase())
        .collect()
}

/// Whether `doc` holds the phrase in order with at most `slop` extra
/// positions between its first token and its last.
fn holds(doc: usize, phrase: &str, slop: usize) -> bool {
    let tokens = tokens(doc);
    let words: Vec<&str> = phrase.split(' ').collect();
    (0..tokens.len()).any(|start| {
        let window = tokens.len().min(start + words.len() + slop);
        let mut wanted = words.iter().peekable();
        for token in &tokens[start..window] {
            wanted.next_if(|word| *word == token);
        }
        tokens[start] == words[0] && wanted.peek().is_none()
    })
}

fn documents(admit: impl Fn(usize) -> bool) -> Vec<u64> {
    let admitted = (0..CORPUS.len()).filter(|&doc| admit(doc));
    admitted.map(|doc| doc as u64).collect()
}

/// Clauses made so far: a query's ids must differ.
static CLAUSES: AtomicU32 = AtomicU32::new(0);

fn lexical(text: &str, phrase: Option<u32>) -> SelectionQuery {
    let query = LexicalQuery {
        text: text.into(),
        analysis: Some(body_spec()),
        phrase: phrase.map(|slop| PhraseMatch { slop }),
        ..Default::default()
    };
    SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: format!("clause {}", CLAUSES.fetch_add(1, Ordering::Relaxed)),
            query: Some(search_query::Query::Lexical(query)),
        })),
    }
}

fn phrase(text: &str, slop: u32) -> SelectionQuery {
    lexical(text, Some(slop))
}

fn word(text: &str) -> SelectionQuery {
    lexical(text, None)
}

fn select(boolean: BooleanQuery) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Boolean(boolean)),
    }
}

async fn query(
    coordinator: &CoordinatorServiceImpl,
    boolean: BooleanQuery,
) -> Result<QueryResponse, tonic::Status> {
    let request = QueryRequest {
        k: 10,
        selection: Some(select(boolean)),
        ..Default::default()
    };
    SearchService::query(coordinator, Request::new(request))
        .await
        .map(|response| response.into_inner())
}

fn scored(response: &QueryResponse) -> Vec<(u64, u32)> {
    let hits = response.hits.iter();
    hits.map(|hit| (hit.doc_id, hit.score.to_bits())).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lone_phrase_clause_answers_as_the_single_leaf_does() {
    let fleet = native_fleet().await;
    for (text, slop) in [
        ("new york", 0),
        ("new york", 1),
        ("new york city", 0),
        ("york new", 5),
        ("york", 0),
        ("dog city", 3),
    ] {
        let clause = || BooleanQuery {
            must: vec![phrase(text, slop)],
            ..Default::default()
        };
        let leaf = bm25(&fleet.coordinator, phrase_request(text, slop)).await;
        let expected = documents(|doc| holds(doc, text, slop as usize));
        assert_eq!(ids(&leaf), expected, "{text:?} slop {slop}");
        for coordinator in [&fleet.coordinator, &fleet.monolith] {
            let boolean = query(coordinator, clause()).await.unwrap();
            assert_eq!(boolean.executed, "boolean:bitmap");
            assert_eq!(scored(&boolean), signature(&leaf.hits), "{text:?} {slop}");
        }
    }
    for handle in fleet.handles {
        handle.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phrases_combine_under_every_gate() {
    let fleet = native_fleet().await;
    let exact = |doc| holds(doc, "new york", 0);
    let near = |doc| holds(doc, "new york", 1);
    let hot_dog = |doc| holds(doc, "hot dog", 0);
    let either = || BooleanQuery {
        should: vec![phrase("new york", 0), phrase("hot dog", 0)],
        ..Default::default()
    };
    let xor = || BooleanQuery {
        minimum_should_match: 1,
        maximum_should_match: 1,
        ..either()
    };
    let cases = [
        (
            "and",
            BooleanQuery {
                must: vec![phrase("new york", 0), phrase("hot dog", 0)],
                ..Default::default()
            },
            documents(|doc| exact(doc) && hot_dog(doc)),
        ),
        ("or", either(), documents(|doc| exact(doc) || hot_dog(doc))),
        ("xor", xor(), documents(|doc| exact(doc) ^ hot_dog(doc))),
        (
            "not",
            BooleanQuery {
                must: vec![word("york")],
                must_not: vec![phrase("new york", 1)],
                ..Default::default()
            },
            documents(|doc| holds(doc, "york", 0) && !near(doc)),
        ),
        (
            "slop without the exact phrase, and not the xor",
            BooleanQuery {
                must: vec![phrase("new york", 1)],
                must_not: vec![phrase("new york", 0), select(xor())],
                ..Default::default()
            },
            documents(|doc| near(doc) && !exact(doc) && !(exact(doc) ^ hot_dog(doc))),
        ),
    ];
    for (gate, boolean, expected) in cases {
        let answer = query(&fleet.coordinator, boolean.clone()).await.unwrap();
        let mut found: Vec<u64> = answer.hits.iter().map(|hit| hit.doc_id).collect();
        found.sort_unstable();
        assert_eq!(found, expected, "{gate}");
        let whole = query(&fleet.monolith, boolean).await.unwrap();
        assert_eq!(scored(&answer), scored(&whole), "{gate}");
    }
    for handle in fleet.handles {
        handle.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_phrase_clause_needs_its_payload_on_every_shard() {
    let node = |offset: usize, positions: bool, bigrams: bool| {
        let mut config = proximity_config(offset as u64, NATIVE_ANALYSIS_BACKEND);
        if !positions {
            config.position_fields.clear();
        }
        if !bigrams {
            config.bigram_fields.clear();
            config.bm25_fields.retain(|field| field != "body.bigrams");
        }
        config
    };
    let clause = |text: &str, slop: u32| BooleanQuery {
        must: vec![word("york")],
        should: vec![phrase(text, slop)],
        ..Default::default()
    };
    // Shard A holds both payloads; shard B bigrams alone, then neither.
    for (bigrams, pair_is_served) in [(true, true), (false, false)] {
        let (a, ha) = start_empty_node(node(0, true, true)).await;
        let (b, hb) = start_empty_node(node(SPLIT, false, bigrams)).await;
        ingest_pairs(&a, &CORPUS[..SPLIT], Some(body_spec())).await;
        ingest_pairs(&b, &CORPUS[SPLIT..], Some(body_spec())).await;
        let coordinator = CoordinatorServiceImpl::new(vec![a, b]).with_bm25(
            Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            Default::default(),
        );
        let pair = query(&coordinator, clause("new york", 0)).await;
        assert_eq!(pair.is_ok(), pair_is_served, "bigrams={bigrams}: {pair:?}");
        for refused in [
            pair.err(),
            query(&coordinator, clause("new york", 1)).await.err(),
            query(&coordinator, clause("new york city", 0)).await.err(),
        ]
        .into_iter()
        .flatten()
        {
            assert_eq!(refused.code(), Code::InvalidArgument, "bigrams={bigrams}");
            assert!(
                refused.message().contains("every shard"),
                "{}",
                refused.message()
            );
        }
        ha.abort();
        hb.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prefix_beside_a_phrase_clause_is_refused_by_name() {
    let fleet = native_fleet().await;
    let mut clause = phrase("new york", 0);
    if let Some(selection_query::Node::Search(SearchQuery {
        query: Some(search_query::Query::Lexical(lexical)),
        ..
    })) = &mut clause.node
    {
        lexical.prefixes = vec![Default::default()];
    }
    let boolean = BooleanQuery {
        must: vec![clause],
        ..Default::default()
    };
    let refused = query(&fleet.coordinator, boolean).await.unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert!(
        refused.message().contains("prefix"),
        "{}",
        refused.message()
    );
    for handle in fleet.handles {
        handle.abort();
    }
}
