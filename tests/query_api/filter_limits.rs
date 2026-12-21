//! Filter text past the CEL front-end's ceilings is the caller's error on
//! every route that takes it. The requests run on a default-sized thread
//! stack, where text the parser followed all the way down would abort the
//! process instead.

use super::stack_depth::on_the_default_thread_stack;
use super::*;
use pipestream_search::cel::MAX_SOURCE_BYTES;

#[test]
fn filters_past_the_ceilings_are_invalid_arguments_on_every_route() {
    on_the_default_thread_stack(refusals);
}

async fn refusals() {
    let (coordinator, qvec, _shards) = start_fleet().await;
    let deep = format!("{}year >= 2{}", "(".repeat(1_500), ")".repeat(1_500));
    let long = format!("year >= 2{}", " ".repeat(MAX_SOURCE_BYTES));
    for (filter, needle) in [(deep, "nests deeper than"), (long, "bytes; the limit is")] {
        let refused = [
            ("lexical", lexical(&coordinator, &filter).await),
            ("vector", vector(&coordinator, &qvec, &filter).await),
            ("hybrid", hybrid(&coordinator, &qvec, &filter).await),
            ("query", selection(&coordinator, &filter).await),
        ];
        for (route, status) in refused {
            assert_eq!(status.code(), tonic::Code::InvalidArgument, "{route}");
            assert!(
                status.message().contains(needle),
                "{route}: {needle:?} not in {:?}",
                status.message()
            );
        }
    }
}

async fn lexical(coordinator: &CoordinatorServiceImpl, filter: &str) -> tonic::Status {
    let request = Bm25SearchRequest {
        text: "zebra".into(),
        k: 4,
        filter: filter.into(),
        ..Default::default()
    };
    coordinator
        .bm25_search(Request::new(request))
        .await
        .unwrap_err()
}

async fn vector(coordinator: &CoordinatorServiceImpl, qvec: &[f32], filter: &str) -> tonic::Status {
    let request = SearchRequest {
        field: "vector".into(),
        vector: qvec.to_vec(),
        k: 4,
        filter: filter.into(),
        ..Default::default()
    };
    coordinator.search(Request::new(request)).await.unwrap_err()
}

async fn hybrid(coordinator: &CoordinatorServiceImpl, qvec: &[f32], filter: &str) -> tonic::Status {
    let request = HybridSearchRequest {
        field: "vector".into(),
        text: "zebra".into(),
        vector: qvec.to_vec(),
        k: 4,
        filter: filter.into(),
        ..Default::default()
    };
    coordinator
        .hybrid_search(Request::new(request))
        .await
        .unwrap_err()
}

async fn selection(coordinator: &CoordinatorServiceImpl, filter: &str) -> tonic::Status {
    let request = QueryRequest {
        request_id: "filter-ceiling".into(),
        k: 4,
        selection: Some(composite(
            SelectionOperator::And,
            vec![lexical_leaf("lex", "zebra"), cel_filter("filter", filter)],
            None,
        )),
        ..Default::default()
    };
    query(coordinator, request).await.unwrap_err()
}
