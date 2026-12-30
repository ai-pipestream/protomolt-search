//! Sums count the rows of a pool: they are refused once a shard is lost to it,
//! over relays too.

use super::behind_relays::{ways, FAILS};
use super::*;
use tonic::Code;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sums_over_a_pool_need_every_shard_behind_a_relay_too() {
    let fleet = FaultyFleet::start().await;
    let sums = AggregateRequest {
        aggregations: vec![Aggregation {
            name: "sum".into(),
            op: AggregateOp::Sum as i32,
            expression: "year".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let request = |selection| QueryRequest {
        k: 8,
        selection: Some(selection),
        aggregate: Some(sums.clone()),
        allow_partial_results: Some(true),
        ..Default::default()
    };
    for stream in [false, true] {
        for (kind, selection) in [
            ("words", lexical_leaf("w", "document")),
            ("vector", dense_leaf("d", &fleet.qvec)),
        ] {
            for (how, fails) in [FAILS[0], FAILS[2]] {
                for (way, over) in ways(&fleet, stream) {
                    let case = format!("{kind}, {how}, stream {stream}, {way}");
                    let whole = query(&over, request(selection.clone())).await;
                    assert_eq!(whole.expect(&case).hits.len(), 8, "{case}");
                    fails(&fleet.faults);
                    let refused = query(&over, request(selection.clone())).await;
                    fleet.faults.heal();
                    let refused = refused.expect_err(&case);
                    assert_eq!(refused.code(), Code::Unavailable, "{case}: {refused}");
                }
            }
        }
    }
}
