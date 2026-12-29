//! What a listing without scores gives when a shard cannot answer: no
//! cursor, no page after one, no count, and a statistic per shard asked.

use super::*;
use pipestream_search::pb::{QueryIssue, QueryIssueReason, QueryStage, QueryStatus};
use tonic::Code;

/// The filters alone, by id, and the documents of a text by a column, two
/// at a time.
fn listings() -> [(&'static str, QueryRequest); 2] {
    let by_year = QuerySort {
        column: "year".into(),
        ..Default::default()
    };
    [
        (
            "filters",
            QueryRequest {
                k: 2,
                selection: Some(cel_filter("f", "year >= 1")),
                ..Default::default()
            },
        ),
        (
            "text",
            QueryRequest {
                k: 2,
                selection: Some(lexical_leaf("lex", "document")),
                sort: vec![by_year],
                ..Default::default()
            },
        ),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partial_listing_gives_no_cursor_and_no_page_after_one() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator();
    for (name, request) in listings() {
        let request = QueryRequest {
            allow_partial_results: Some(true),
            ..request
        };
        let whole = query(&coordinator, request.clone()).await.unwrap();
        assert_eq!(whole.status, QueryStatus::Success as i32, "{name}");
        assert_eq!(whole.coverage, coverage(2, 2, 0), "{name}");
        assert!(!whole.next_cursor.is_empty(), "{name}: a next page");

        fleet.faults.refuse("BrowseShard", Code::Unavailable);
        let partial = query(&coordinator, request.clone()).await;
        let resumed = QueryRequest {
            cursor: whole.next_cursor,
            ..request
        };
        let resumed = query(&coordinator, resumed).await;
        fleet.faults.heal();
        let partial = partial.unwrap();
        assert_eq!(partial.hits.len(), 2, "{name}: shard 0 fills the page");
        assert!(partial.next_cursor.is_empty(), "{name}");
        assert_eq!(partial.coverage, coverage(2, 1, 1), "{name}");
        let lost = QueryIssue {
            reason: QueryIssueReason::ShardUnavailable as i32,
            stage: QueryStage::Browse as i32,
            shard: Some(1),
            target: fleet.primary.clone(),
            detail: "BrowseShard refused by the test".into(),
            rows_retained: 0,
        };
        assert_eq!(partial.issues, [lost], "{name}");
        let error = resumed.expect_err("a page after a cursor needs every shard");
        assert_eq!(error.code(), Code::Unavailable, "{name}: {error}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_count_over_a_listing_names_the_shard_it_lacks() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator();
    let [(_, listing), _] = listings();
    let counted = QueryRequest {
        aggregate: Some(AggregateRequest {
            aggregations: vec![Aggregation {
                name: "years".into(),
                expression: "year".into(),
                op: AggregateOp::Count as i32,
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..listing
    };
    let whole = query(&coordinator, counted.clone()).await.unwrap();
    assert_eq!(whole.aggregate.unwrap().matched, N_DOCS as u64 - 1);
    for down in [false, true] {
        match down {
            false => fleet.faults.refuse("BrowseShard", Code::Unavailable),
            true => fleet.faults.take_down(Code::Unavailable),
        }
        let count = query(&coordinator, counted.clone()).await;
        fleet.faults.heal();
        let error = count.expect_err("a count over part of the fleet");
        assert_eq!(error.code(), Code::Unavailable, "{error}");
        let named = "an aggregation over a browse needs every shard, and shard 1 stopped";
        assert!(error.message().starts_with(named), "{error}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listing_lists_the_statistics_of_every_shard_it_asked() {
    let fleet = FaultyFleet::start().await;
    fleet.faults.refuse("BrowseShard", Code::Unavailable);
    for (name, request) in listings() {
        let request = QueryRequest {
            include_shard_stats: true,
            ..request
        };
        let answer = query(&fleet.coordinator(), request).await.unwrap();
        let listed: Vec<_> = answer
            .shard_stats
            .iter()
            .map(|stats| (stats.shard, stats.stage, stats.status, stats.rows_received))
            .collect();
        let browse = QueryStage::Browse as i32;
        assert_eq!(
            listed,
            [
                (0, browse, QueryStatus::Success as i32, 2),
                (1, browse, QueryStatus::Failed as i32, 0),
            ],
            "{name}"
        );
    }
    fleet.faults.heal();
}
