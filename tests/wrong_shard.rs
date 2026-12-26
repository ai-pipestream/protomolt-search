//! A node that answers at the address of another shard: `ClusterHealth`
//! names it, and the fleet does not count as ready.

mod common;

use common::Cluster;
use pipestream_search::coordinator::{CoordinatorServiceImpl, FleetReadiness};
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{ClusterHealthRequest, ClusterHealthResponse, HealthStatus};

async fn health(coordinator: &CoordinatorServiceImpl) -> ClusterHealthResponse {
    let request = tonic::Request::new(ClusterHealthRequest::default());
    let report = coordinator.cluster_health(request).await.unwrap();
    report.into_inner()
}

/// The status of each target, in the order of the report.
fn grades(report: &ClusterHealthResponse) -> Vec<HealthStatus> {
    report.targets.iter().map(|t| t.status()).collect()
}

/// Three shards of 1,000 rows each, and a second node with shard 0's rows.
#[tokio::test]
async fn a_node_of_another_shard_is_named_and_the_fleet_is_not_ready() {
    use HealthStatus::{Critical, Ok, Warn};
    let cluster = Cluster::start(3_000, 64, true).await;
    let copy = Cluster::start(3_000, 64, true).await;
    let (right, shard0) = (cluster.node_addrs.clone(), copy.node_addrs[0].clone());

    let report = health(&CoordinatorServiceImpl::new(right.clone())).await;
    assert_eq!((report.status(), grades(&report)), (Ok, vec![Ok, Ok, Ok]));
    assert!(FleetReadiness::of(&report, 3).is_ready());

    let mut nodes = right.clone();
    nodes[1] = shard0.clone();
    let report = health(&CoordinatorServiceImpl::new(nodes)).await;
    assert_eq!(report.status(), Critical);
    assert_eq!(grades(&report), [Critical, Critical, Ok], "{report:?}");
    let named = &report.targets[1];
    assert!(named.reachable && named.health.is_some());
    for part in ["ids 0..1000", "shard 0", &right[0]] {
        assert!(named.error.contains(part), "{part}: {}", named.error);
    }
    let state = FleetReadiness::of(&report, 3);
    assert_eq!((state.reachable, state.misconfigured.len()), (3, 2));
    assert!(!state.can_become_ready());

    let replicated =
        CoordinatorServiceImpl::new(right.clone()).with_replicas(vec![None, Some(shard0), None]);
    let report = health(&replicated).await;
    assert_eq!(report.status(), Warn, "shard 1 still has its primary");
    assert_eq!(grades(&report), [Ok, Ok, Ok, Critical], "{report:?}");
    assert!(report.targets[3].error.contains(&right[1]));
    assert!(!FleetReadiness::of(&report, 3).is_ready());

    cluster.shutdown().await;
    copy.shutdown().await;
}
