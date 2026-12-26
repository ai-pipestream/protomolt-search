//! `minimum_should_match` and `maximum_should_match` together: at least, at
//! most and exactly N of the SHOULD clauses, XOR among them, across shards.

use std::collections::BTreeMap;

use super::*;

/// Whether document `id` matches each clause of [`clauses`].
fn matches(id: usize) -> [bool; 3] {
    [id.is_multiple_of(2), id < 4, id >= 2]
}

/// A text clause and two filters: "zebra" is in the even documents, and a
/// document's year is its number.
fn clauses() -> Vec<SelectionQuery> {
    vec![
        lexical_leaf("zebra", "zebra"),
        cel_filter("low", "year < 4"),
        cel_filter("high", "year >= 2"),
    ]
}

fn bounded(
    must: Vec<SelectionQuery>,
    should: Vec<SelectionQuery>,
    must_not: Vec<SelectionQuery>,
    (minimum, maximum): (u32, u32),
) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Boolean(BooleanQuery {
            must,
            should,
            must_not,
            minimum_should_match: minimum,
            maximum_should_match: maximum,
            aggregate: None,
        })),
    }
}

fn xor() -> SelectionQuery {
    bounded(vec![], clauses()[..2].to_vec(), vec![], (1, 1))
}

/// The matching documents, each with its score's bits.
async fn answer(
    coordinator: &CoordinatorServiceImpl,
    selection: SelectionQuery,
) -> BTreeMap<u64, u32> {
    let request = QueryRequest {
        k: N_DOCS as u32,
        selection: Some(selection),
        ..Default::default()
    };
    let response = query(coordinator, request).await.unwrap();
    assert_eq!(response.executed, "boolean:bitmap");
    rows(&response).into_iter().collect()
}

fn documents(admit: impl Fn(usize) -> bool) -> Vec<u64> {
    (0..N_DOCS)
        .filter(|&id| admit(id))
        .map(|id| id as u64)
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_document_matches_between_the_minimum_and_the_maximum_of_the_should_clauses() {
    let (coordinator, _qvec, _handles) = start_fleet().await;
    let everything = || vec![lexical_leaf("body", "document")];
    for must in [vec![], everything()] {
        let loose = bounded(must.clone(), clauses(), vec![], (1, 0));
        let unbounded = answer(&coordinator, loose).await;
        for minimum in 1..=3 {
            for maximum in minimum..=3 {
                let selection = bounded(must.clone(), clauses(), vec![], (minimum, maximum));
                let found = answer(&coordinator, selection).await;
                let named = format!("{} must, {minimum} to {maximum}", must.len());
                let expected = documents(|id| {
                    let count = matches(id).iter().filter(|matched| **matched).count() as u32;
                    (minimum..=maximum).contains(&count)
                });
                assert_eq!(
                    found.keys().copied().collect::<Vec<_>>(),
                    expected,
                    "{named}"
                );
                for (id, score) in found {
                    assert_eq!(score, unbounded[&id], "{named}: the score of document {id}");
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upper_bound_beside_a_must_admits_documents_that_match_no_should_clause() {
    let (coordinator, _qvec, _handles) = start_fleet().await;
    let body = lexical_leaf("body", "document");
    // Beside a MUST the minimum stays zero: at most one of the two.
    let two = clauses()[..2].to_vec();
    let found = answer(&coordinator, bounded(vec![body], two, vec![], (0, 1))).await;
    let expected = documents(|id| !(matches(id)[0] && matches(id)[1]));
    assert_eq!(found.into_keys().collect::<Vec<_>>(), expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn xor_nests_under_every_clause_list() {
    let (coordinator, _qvec, _handles) = start_fleet().await;
    let either = |id: usize| matches(id)[0] ^ matches(id)[1];
    let high = || cel_filter("only_high", "year >= 3");
    let body = || lexical_leaf("body", "document");
    let cases = [
        ("root", xor(), documents(either)),
        (
            "must",
            bounded(vec![high(), xor()], vec![], vec![], (0, 0)),
            documents(|id| id >= 3 && either(id)),
        ),
        (
            "should",
            bounded(vec![], vec![high(), xor()], vec![], (2, 2)),
            documents(|id| id >= 3 && either(id)),
        ),
        (
            "must_not",
            bounded(vec![body()], vec![], vec![xor()], (0, 0)),
            documents(|id| !either(id)),
        ),
    ];
    for (place, selection, expected) in cases {
        let found = answer(&coordinator, selection).await;
        assert_eq!(found.into_keys().collect::<Vec<_>>(), expected, "{place}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn should_bounds_no_document_can_meet_are_refused() {
    let (coordinator, _qvec, _handles) = start_fleet().await;
    let body = || vec![lexical_leaf("body", "document")];
    let cases = [
        (
            vec![],
            clauses(),
            (1, 4),
            "maximum_should_match 4 exceeds 3",
        ),
        (
            vec![],
            clauses(),
            (4, 0),
            "minimum_should_match 4 exceeds 3",
        ),
        (vec![], clauses(), (3, 2), "maximum_should_match 2 is below"),
        (body(), clauses(), (2, 1), "maximum_should_match 1 is below"),
        (body(), vec![], (0, 1), "maximum_should_match 1 exceeds 0"),
    ];
    for (must, should, bounds, needle) in cases {
        let selection = bounded(must, should, vec![], bounds);
        // The bounds are checked at any depth.
        let outer = lexical_leaf("outer", "document");
        let nested = bounded(vec![outer], vec![], vec![selection.clone()], (0, 0));
        for selection in [selection, nested] {
            let request = QueryRequest {
                k: 1,
                selection: Some(selection),
                ..Default::default()
            };
            let refused = query(&coordinator, request).await.unwrap_err();
            assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{needle}");
            assert!(refused.message().contains(needle), "{}", refused.message());
        }
    }
}
