//! A child of a relay is away, and the filter rules it out. The relay does not
//! know the filter when a query begins, so it cannot know that nobody needs the
//! child: the answer has every row, and says what it did not hear from.

use super::hybrid_shards::placed_over;
use super::queries::answer;
use super::query_ruled_out::of_blue;
use super::ruled_out_down::{below_a_relay_of, SOON};
use super::*;

/// Shard 0 holds red rows only, which the filter rules out, and shard 1 blue ones.
/// Their rows follow on each other, as a relay wants them to.
async fn children() -> (Vec<NodeLink>, Faults) {
    let rows = ROWS as u64;
    let (red, blue) = (node(0, None).await, node(rows, None).await);
    delete(&red, (0..rows).filter(|row| row % 2 == 1).collect()).await;
    let even = (0..rows).filter(|row| row % 2 == 0);
    delete(&blue, even.map(|row| rows + row).collect()).await;
    let faults = Faults::default();
    let (red, _served) = serve_faulty_in_process(red.as_ref().clone(), faults.clone());
    (vec![red, NodeLink::local(blue)], faults)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_lacks_no_row_for_a_ruled_out_child_that_is_away() {
    let (children, faults) = children().await;
    let service = below_a_relay_of(placed_over(&children), SOON).await;
    for (name, query) in queries() {
        let mut query = QueryRequest {
            shard_timeout_ms: Some(1_000),
            allow_partial_results: Some(true),
            ..of_blue(query)
        };
        let whole = answer(&service, &query).await.expect(name);
        assert_eq!(whole.status, QueryStatus::Success as i32, "{name}");
        for frozen in [false, true] {
            let case = format!("{name}, frozen {frozen}");
            match frozen {
                false => faults.take_down(tonic::Code::Unavailable),
                true => faults.freeze(),
            }
            query.allow_partial_results = Some(true);
            let found = tokio::time::timeout(SOON, answer(&service, &query)).await;
            query.allow_partial_results = Some(false);
            let strict = answer(&service, &query).await;
            faults.heal();
            let found = found.expect(&case).expect(&case);
            assert_eq!(found.hits, whole.hits, "{case}");
            assert_eq!(found.groups, whole.groups, "{case}");
            let coverage = found.coverage.unwrap();
            let shards = (coverage.shards_complete, coverage.shards_missing);
            assert_eq!(shards, (2, 1), "{case}");
            let lost: Vec<&str> = found.issues.iter().map(|it| &it.target[..]).collect();
            assert_eq!(lost, ["in-process://a"], "{case}");
            strict.expect_err(&case);
        }
    }
}
