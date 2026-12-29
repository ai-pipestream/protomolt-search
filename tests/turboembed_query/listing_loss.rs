//! A listing without scores when a shard cannot answer: the rows of the
//! other shards under a warning when the request accepts a partial answer,
//! and a failed query when it does not, at the root and through a relay.

use super::filters_alone::{ids, lexical, loaded_node, DOCS};
use super::*;
use common::faulty_node::{serve_faulty, Faults};
use pipestream_search::harness::start_relay;
use pipestream_search::pb::{
    filter_query, FilterQuery, QueryCoverage, QueryIssueReason, QueryResponse, QuerySort,
    QueryStage, QueryStatus,
};
use tonic::Code;

/// The start of 2024 and of 2025 in the units of the date column.
const IN_2024: &str = "doc_date >= 1704067200000000 && doc_date < 1735689600000000";

/// Three shards over the same documents. The last one fails on demand.
struct Fleet {
    shards: Vec<String>,
    faults: Faults,
}

impl Fleet {
    async fn start() -> Self {
        let vectors = unit_vectors(DOCS.len(), DIM, 11);
        let faults = Faults::default();
        let mut shards = Vec::new();
        for (shard, faults) in [Faults::default(), Faults::default(), faults.clone()]
            .into_iter()
            .enumerate()
        {
            let node = loaded_node((shard * DOCS.len()) as u64, &vectors).await;
            shards.push(serve_faulty(node, faults).await.0);
        }
        Self { shards, faults }
    }

    /// The root over the shards, and the root over the first shard and a
    /// relay over the other two. Each comes with the shards that are left
    /// when the last one fails: a relay that cannot list all its rows lists
    /// none.
    async fn roots(&self) -> [(&'static str, CoordinatorServiceImpl, usize); 2] {
        let over = |addrs| reading_filters(CoordinatorServiceImpl::new(addrs));
        let (relay, _, _) = start_relay(self.shards[1..].to_vec()).await;
        [
            ("shards", over(self.shards.clone()), 2),
            ("a relay", over(vec![self.shards[0].clone(), relay]), 1),
        ]
    }
}

async fn ask(
    root: &CoordinatorServiceImpl,
    request: &QueryRequest,
    allow_partial_results: Option<bool>,
) -> Result<QueryResponse, tonic::Status> {
    let request = QueryRequest {
        allow_partial_results,
        ..request.clone()
    };
    let answer = SearchService::query(root, Request::new(request)).await?;
    Ok(answer.into_inner())
}

/// The ids of the first `shards` shards in `answer`, in its order.
fn of_shards(answer: &QueryResponse, shards: usize) -> Vec<u64> {
    let end = (shards * DOCS.len()) as u64;
    ids(answer).into_iter().filter(|id| *id < end).collect()
}

/// Every kind of listing over the documents of 2024, with the route that
/// serves it and the ids it lists of the first shard.
fn listings() -> [(QueryRequest, &'static str, &'static [u64]); 5] {
    let by_date = || {
        vec![QuerySort {
            column: "doc_date".into(),
            ..Default::default()
        }]
    };
    let sorted = |text| QueryRequest {
        sort: by_date(),
        ..lexical(text, 100)
    };
    let filter = QueryRequest {
        k: 100,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Filter(FilterQuery {
                id: "year".into(),
                predicate: Some(filter_query::Predicate::Cel(IN_2024.into())),
            })),
        }),
        ..Default::default()
    };
    let filter_by_date = QueryRequest {
        sort: by_date(),
        ..filter.clone()
    };
    [
        (lexical("in 2024", 100), "bm25_search+browse", &[1, 0, 3, 5]),
        (sorted("in 2024"), "browse", &[3, 1, 0, 5]),
        (sorted("recalls"), "browse_shard:lexical", &[2, 1, 0]),
        (filter, "browse", &[0, 1, 3, 5]),
        (filter_by_date, "browse", &[3, 1, 0, 5]),
    ]
}

/// The calls the last shard refuses, and the stage its loss is reported at:
/// every call, so that it holds no version to read at; the scoring round of
/// the text; and the listing alone, after the text was scored on it.
fn faults(lexical: &'static str) -> [(&'static str, QueryStage); 3] {
    [
        ("every call", QueryStage::Admission),
        (lexical, QueryStage::Lexical),
        ("BrowseShard", QueryStage::Browse),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listing_without_a_shard_warns_or_fails_as_the_request_asks() {
    for (stream, lexical) in [(true, "Bm25QueryStream"), (false, "Bm25Query")] {
        each_listing_without_a_shard(stream, lexical).await;
    }
}

/// Every listing with the last shard lost, its text scored through the call
/// named `lexical`.
async fn each_listing_without_a_shard(stream: bool, lexical: &'static str) {
    let fleet = Fleet::start().await;
    for (root_name, root, left) in fleet.roots().await {
        let root = root.with_bm25_stream(stream);
        for (request, route, of_the_first) in listings() {
            let whole = ask(&root, &request, None).await.unwrap();
            assert_eq!(whole.executed, route, "{root_name}");
            assert_eq!(whole.status, QueryStatus::Success as i32, "{route}");
            assert_eq!(whole.hits.len(), 3 * of_the_first.len(), "{route}");
            assert_eq!(of_shards(&whole, 1), of_the_first, "{route}");
            for (refused, stage) in faults(lexical) {
                if stage == QueryStage::Lexical && route != "bm25_search+browse" {
                    continue;
                }
                let case = format!("{route} over {root_name}, {refused} refused");
                match stage {
                    QueryStage::Admission => fleet.faults.take_down(Code::Unavailable),
                    _ => fleet.faults.refuse(refused, Code::Unavailable),
                }
                let partial = ask(&root, &request, Some(true)).await;
                let strict = ask(&root, &request, Some(false)).await;
                fleet.faults.heal();
                let partial = partial.unwrap_or_else(|error| panic!("{case}: {error}"));
                assert_eq!(ids(&partial), of_shards(&whole, left), "{case}");
                assert_eq!(partial.executed, route, "{case}");
                assert_the_last_shard_is_missing(&case, &partial, left, stage);
                let error = strict.expect_err("no partial answer was accepted");
                assert_eq!(error.code(), Code::Unavailable, "{case}: {error}");
            }
        }
    }
}

/// A WARN answer that counts what stands behind the root's last address as
/// missing and names it once, at `stage`.
fn assert_the_last_shard_is_missing(
    case: &str,
    answer: &QueryResponse,
    left: usize,
    stage: QueryStage,
) {
    assert_eq!(answer.status, QueryStatus::Warn as i32, "{case}");
    assert!(answer.next_cursor.is_empty(), "{case}");
    let coverage = QueryCoverage {
        shards_planned: left as u32 + 1,
        shards_complete: left as u32,
        shards_missing: 1,
        ..Default::default()
    };
    assert_eq!(answer.coverage, Some(coverage), "{case}");
    assert_eq!(answer.issues.len(), 1, "{case}: {:?}", answer.issues);
    let issue = &answer.issues[0];
    assert_eq!(
        (issue.reason, issue.stage, issue.shard),
        (
            QueryIssueReason::ShardUnavailable as i32,
            stage as i32,
            Some(left as u32)
        ),
        "{case}: {issue:?}"
    );
}
