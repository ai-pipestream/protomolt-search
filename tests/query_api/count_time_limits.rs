//! What ends a count: the shard timeout ends each of its rounds, and the caller's gRPC
//! deadline ends the whole. The query timeout is for searches.

use super::replica_failover::{health, WELL};
use super::*;
use common::in_process_node::after;
use pipestream_search::coordinator::FanoutLimits;
use pipestream_search::pb::{AggregateResponse, HealthStatus, PercentileSpec, QueryIssueReason};
use std::time::Duration;

/// A count with a median, for which the coordinator asks each shard again and again.
fn median(caller: Option<&str>) -> Request<AggregateRequest> {
    let mut request = Request::new(AggregateRequest {
        percentiles: vec![PercentileSpec {
            name: "median".into(),
            expression: "double(year) * 1.37".into(),
            percentiles: vec![50.0],
        }],
        ..Default::default()
    });
    if let Some(limit) = caller {
        let limit = limit.parse().unwrap();
        request.metadata_mut().insert("grpc-timeout", limit);
    }
    request
}

async fn count(
    coordinator: &CoordinatorServiceImpl,
    request: Request<AggregateRequest>,
) -> Result<AggregateResponse, tonic::Status> {
    Ok(coordinator.aggregate(request).await?.into_inner())
}

/// With the default limits, two minutes each, a median whose rounds take three seconds
/// needs more than three minutes.
#[tokio::test(start_paused = true)]
async fn a_count_of_many_slow_rounds_outlasts_the_query_timeout() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator();
    let quick = after(0, count(&coordinator, median(None))).await.unwrap();
    let rounds = fleet.faults.calls("QuantileCounts") as u32;
    assert!(rounds * 3 > 120, "{rounds} rounds");
    let late = Duration::from_secs(3);
    fleet.faults.slow_start("QuantileCounts", late);
    let slow = after(rounds * 3_000, count(&coordinator, median(None))).await;
    assert_eq!(slow.unwrap(), quick);

    // The caller's own deadline ends it, less what assembles an answer. That says
    // nothing about the shard.
    let ended = after(9_500, count(&coordinator, median(Some("10S")))).await;
    let error = ended.unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");
    let told = "quantile counts exceeded the time the request had for its shards";
    assert!(error.message().contains(told), "{error}");
    fleet.faults.heal();
    assert_eq!(
        health(&coordinator).await,
        (HealthStatus::Ok, vec![WELL; 2])
    );
}

/// An operator who gives searches half a second still gets a count that takes one.
#[tokio::test(start_paused = true)]
async fn a_short_query_timeout_leaves_a_count_its_shard_timeout() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator().with_limits(FanoutLimits {
        query_timeout: Duration::from_millis(500),
        shard_timeout: Duration::from_secs(2),
        ..Default::default()
    });
    let quick = after(0, count(&coordinator, median(None))).await.unwrap();
    let late = Duration::from_secs(1);
    fleet.faults.slow_start("AggregateShard", late);
    let slow = after(1_000, count(&coordinator, median(None))).await;
    assert_eq!(slow.unwrap(), quick);
    fleet.faults.heal();

    fleet.faults.hang("AggregateShard");
    let hung = after(2_000, count(&coordinator, median(None))).await;
    let error = hung.unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");
    let told = "aggregation exceeded the shard timeout";
    assert!(error.message().contains(told), "{error}");
    fleet.faults.heal();
    let timed_out = QueryIssueReason::ShardTimeout;
    let marked = (true, HealthStatus::Warn, timed_out);
    let fleet_health = (HealthStatus::Warn, vec![WELL, marked]);
    assert_eq!(health(&coordinator).await, fleet_health);
}
