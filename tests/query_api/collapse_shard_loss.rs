//! A collapse by `parent_id` or `group_id` when a shard is lost before the
//! lineage read: it goes on without the shard where the request accepts a
//! partial answer, and without the rows kept from it, whose lineage no other
//! shard knows.

use super::*;
use pipestream_search::pb::{CollapseSpec, QueryStatus};
use tonic::Code;

const LINEAGE: [&str; 2] = ["parent_id", "group_id"];

/// Every row of the fleet, collapsed by `column` when one is named.
fn every_row(fleet: &FaultyFleet, column: Option<&str>, partial: Option<bool>) -> QueryRequest {
    QueryRequest {
        k: N_DOCS as u32,
        selection: Some(dense_leaf("vec", &fleet.qvec)),
        collapse: column.map(|column| CollapseSpec {
            column: column.into(),
            map_key: None,
            inner_hits: 0,
        }),
        allow_partial_results: partial,
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lineage_collapse_over_a_lost_shard_warns_or_fails_as_the_request_asks() {
    let fleet = FaultyFleet::start().await;
    let lenient = fleet.coordinator();
    let strict = fleet.coordinator().with_allow_partial_results(false);
    fleet.faults.take_down(Code::Unavailable);
    for column in LINEAGE {
        let partial = query(&lenient, every_row(&fleet, Some(column), None))
            .await
            .unwrap();
        assert_eq!(partial.status, QueryStatus::Warn as i32, "{column}");
        assert!(!partial.hits.is_empty(), "{column}");
        assert!(
            partial.hits.iter().all(|h| h.doc_id < SHARD_DOCS as u64),
            "{column}"
        );
        // The request's own choice, and the server's where it makes none.
        for (coordinator, asked) in [(&lenient, Some(false)), (&strict, None)] {
            let error = query(coordinator, every_row(&fleet, Some(column), asked))
                .await
                .expect_err("no partial answer was accepted");
            assert_eq!(error.code(), Code::Unavailable, "{column}: {error}");
        }
    }
    fleet.faults.heal();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kept_row_whose_lineage_only_the_lost_shard_knows_is_not_collapsed() {
    let fleet = FaultyFleet::start_with_identities(true).await;
    let coordinator = fleet.coordinator().with_stream_search(true);
    fleet.faults.rows_then_fail(Code::Unavailable);
    // Without a collapse the rows shard 1 sent stay in a partial answer.
    let kept = query(&coordinator, every_row(&fleet, None, None))
        .await
        .unwrap();
    assert_eq!(kept.status, QueryStatus::Warn as i32);
    assert_eq!(kept.issues[0].shard, Some(1));
    assert_eq!(kept.issues[0].rows_retained, SHARD_DOCS as u64);
    assert_eq!(kept.hits.len(), N_DOCS);
    for column in LINEAGE {
        let collapsed = query(&coordinator, every_row(&fleet, Some(column), None))
            .await
            .unwrap();
        assert_eq!(collapsed.status, QueryStatus::Warn as i32, "{column}");
        assert_eq!(collapsed.coverage, coverage(2, 1, 1), "{column}");
        assert!(!collapsed.hits.is_empty(), "{column}");
        let mut hits = collapsed.hits.iter();
        assert!(hits.all(|hit| hit.doc_id < SHARD_DOCS as u64), "{column}");
    }
    fleet.faults.heal();
}
