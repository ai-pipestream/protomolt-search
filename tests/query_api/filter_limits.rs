//! Filter text past the CEL front-end's ceilings is the caller's error on
//! the lexical, vector, hybrid and query routes, and text at the nesting
//! ceiling is served on each. The requests run on a default-sized thread
//! stack, where text the parser followed all the way down would abort the
//! process instead.

use super::stack_depth::on_the_default_thread_stack;
use super::*;
use pipestream_search::cel::{MAX_NESTING, MAX_SOURCE_BYTES};

type Answer = Result<(), tonic::Status>;

fn parenthesized(levels: usize) -> String {
    format!("{}year >= 2{}", "(".repeat(levels), ")".repeat(levels))
}

#[test]
fn filters_past_the_ceilings_are_invalid_arguments_on_every_route() {
    on_the_default_thread_stack(refusals);
}

async fn refusals() {
    let (coordinator, qvec, _shards) = start_fleet().await;
    let deep = parenthesized(1_500);
    let long = format!("year >= 2{}", " ".repeat(MAX_SOURCE_BYTES));
    for (filter, needle) in [(deep, "nests deeper than"), (long, "bytes; the limit is")] {
        for (route, answer) in answers(&coordinator, &qvec, &filter).await {
            let status = answer.unwrap_err();
            assert_eq!(status.code(), tonic::Code::InvalidArgument, "{route}");
            assert!(
                status.message().contains(needle),
                "{route}: {needle:?} not in {:?}",
                status.message()
            );
        }
    }
}

#[test]
fn a_filter_at_the_nesting_ceiling_is_served_on_every_route() {
    on_the_default_thread_stack(served);
}

/// A filter leaf on its own reaches the compiler as written. Leaves
/// joined under one AND each take a bracket, so they are served one
/// level under the ceiling.
async fn served() {
    let (coordinator, qvec, _shards) = start_fleet().await;
    for (route, answer) in answers(&coordinator, &qvec, &parenthesized(MAX_NESTING)).await {
        answer.unwrap_or_else(|status| panic!("{route}: {status}"));
    }
    let joined = parenthesized(MAX_NESTING - 1);
    selection(&coordinator, &[&joined, &joined]).await.unwrap();
}

async fn answers(
    coordinator: &CoordinatorServiceImpl,
    qvec: &[f32],
    filter: &str,
) -> [(&'static str, Answer); 4] {
    [
        ("lexical", lexical(coordinator, filter).await),
        ("vector", vector(coordinator, qvec, filter).await),
        ("hybrid", hybrid(coordinator, qvec, filter).await),
        ("query", selection(coordinator, &[filter]).await),
    ]
}

async fn lexical(coordinator: &CoordinatorServiceImpl, filter: &str) -> Answer {
    let request = Bm25SearchRequest {
        text: "zebra".into(),
        k: 4,
        filter: filter.into(),
        ..Default::default()
    };
    coordinator
        .bm25_search(Request::new(request))
        .await
        .map(drop)
}

async fn vector(coordinator: &CoordinatorServiceImpl, qvec: &[f32], filter: &str) -> Answer {
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        vector: qvec.to_vec(),
        k: 4,
        filter: filter.into(),
        ..Default::default()
    };
    coordinator.search(Request::new(request)).await.map(drop)
}

async fn hybrid(coordinator: &CoordinatorServiceImpl, qvec: &[f32], filter: &str) -> Answer {
    let request = HybridSearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        text: "zebra".into(),
        vector: qvec.to_vec(),
        k: 4,
        filter: filter.into(),
        ..Default::default()
    };
    coordinator
        .hybrid_search(Request::new(request))
        .await
        .map(drop)
}

async fn selection(coordinator: &CoordinatorServiceImpl, filters: &[&str]) -> Answer {
    let mut clauses = vec![lexical_leaf("lex", "zebra")];
    for (ordinal, filter) in filters.iter().enumerate() {
        clauses.push(cel_filter(&format!("filter-{ordinal}"), filter));
    }
    let request = QueryRequest {
        request_id: "filter-ceiling".into(),
        k: 4,
        selection: Some(composite(SelectionOperator::And, clauses, None)),
        ..Default::default()
    };
    query(coordinator, request).await.map(drop)
}
