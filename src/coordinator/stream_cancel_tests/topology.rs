//! Topology validation, hot snapshots, cutover, and stable key routing.

use super::*;
use crate::coordinator::topology::{AT_FREEZE_CHECK, BEFORE_PUBLISH};

pub(super) fn route(addr: &str, lo: u64, hi: u64) -> TopologyRoute {
    TopologyRoute {
        addr: addr.to_string(),
        replica: None,
        hash_range: Some((lo, hi)),
        placement: None,
        slot_offset: None,
    }
}

#[test]
fn topology_refuses_ragged_or_incomplete_hash_space() {
    assert!(
        build_topology(1, vec![route("a", 0, 9), route("b", 11, u64::MAX)], None)
            .err()
            .expect("gap must be refused")
            .contains("gap or overlap")
    );
    assert!(
        build_topology(1, vec![route("a", 0, 10), route("b", 10, u64::MAX)], None)
            .err()
            .expect("overlap must be refused")
            .contains("gap or overlap")
    );
    assert!(build_topology(
        1,
        vec![
            route("a", 0, u64::MAX),
            TopologyRoute {
                addr: "b".to_string(),
                replica: None,
                hash_range: None,
                placement: None,
                slot_offset: None,
            }
        ],
        None
    )
    .err()
    .expect("ragged ranges must be refused")
    .contains("every shard or none"));
    assert!(build_topology(
        1,
        vec![
            TopologyRoute {
                addr: "a".into(),
                replica: Some("b".into()),
                hash_range: Some((0, 9)),
                placement: None,
                slot_offset: None,
            },
            route("b", 10, u64::MAX),
        ],
        None,
    )
    .err()
    .expect("a replica cannot also serve another logical shard")
    .contains("duplicate topology endpoint"));
}

#[test]
fn hot_topology_snapshots_one_generation_per_request() {
    let coordinator = CoordinatorServiceImpl::new(vec!["old".to_string()])
        .with_topology_generation(4)
        .with_hot_topology(vec![Some((0, u64::MAX))])
        .unwrap();
    let old = coordinator.request_snapshot().unwrap();

    coordinator
        .reload_topology(5, vec![route("new", 0, u64::MAX)], None)
        .unwrap();
    let new = coordinator.request_snapshot().unwrap();

    assert_eq!(old.topology_generation, 4);
    assert_eq!(old.node_addrs, vec!["old"]);
    assert_eq!(new.topology_generation, 5);
    assert_eq!(new.node_addrs, vec!["new"]);
    assert_eq!(coordinator.current_topology_generation(), 5);
    assert!(coordinator
        .reload_topology(5, vec![route("newer", 0, u64::MAX)], None)
        .unwrap_err()
        .contains("must increase"));
}

#[tokio::test]
async fn cutover_barrier_publishes_a_new_shard_count_atomically() {
    let coordinator = CoordinatorServiceImpl::new(vec!["old".to_string()])
        .with_topology_generation(4)
        .with_hot_topology(vec![Some((0, u64::MAX))])
        .unwrap();
    let frozen = SearchService::freeze_topology_writes(
        &coordinator,
        Request::new(FreezeTopologyWritesRequest {
            collection: String::new(),
            required_topology_generation: 4,
        }),
    )
    .await
    .unwrap()
    .into_inner();
    assert!(coordinator
        .reload_topology(5, vec![route("other", 0, u64::MAX)], None)
        .unwrap_err()
        .contains("frozen writes"));

    let split = u64::MAX / 2;
    SearchService::publish_topology(
        &coordinator,
        Request::new(PublishTopologyRequest {
            collection: String::new(),
            placement: None,
            cutover_token: frozen.cutover_token,
            generation: 5,
            shards: vec![
                crate::pb::PublishedTopologyShard {
                    addr: "a:50051".into(),
                    replica: String::new(),
                    hash_lo: 0,
                    hash_hi: split,
                    has_placement: false,
                    placement: 0,
                    slot_offset: Some(0),
                },
                crate::pb::PublishedTopologyShard {
                    addr: "b:50051".into(),
                    replica: String::new(),
                    hash_lo: split + 1,
                    hash_hi: u64::MAX,
                    has_placement: false,
                    placement: 0,
                    slot_offset: Some(1_000),
                },
            ],
        }),
    )
    .await
    .unwrap();
    assert_eq!(coordinator.current_topology_generation(), 5);
    assert_eq!(coordinator.current_topology_routes().len(), 2);
    let (_, routed) = coordinator.route_stable_key(b"stable-product-id").unwrap();
    assert!(routed < 2);

    let frozen = SearchService::freeze_topology_writes(
        &coordinator,
        Request::new(FreezeTopologyWritesRequest {
            collection: String::new(),
            required_topology_generation: 5,
        }),
    )
    .await
    .unwrap()
    .into_inner();
    let aborted = SearchService::abort_topology_cutover(
        &coordinator,
        Request::new(AbortTopologyCutoverRequest {
            collection: String::new(),
            cutover_token: frozen.cutover_token,
        }),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(aborted.topology_generation, 5);
}

/// A reload that passed the cutover check just before a freeze claimed the
/// cutover publishes while that freeze waits: the freeze is refused, and
/// neither the write gate nor the claim outlives it.
#[tokio::test]
async fn a_freeze_overtaken_by_a_newer_topology_is_refused_and_leaves_nothing_held() {
    let coordinator = CoordinatorServiceImpl::new(vec!["old".to_string()])
        .with_topology_generation(4)
        .with_hot_topology(vec![Some((0, u64::MAX))])
        .unwrap();
    let write = coordinator.write_gate.clone().read_owned().await;
    let mut freeze = SearchService::freeze_topology_writes(
        &coordinator,
        Request::new(FreezeTopologyWritesRequest {
            collection: String::new(),
            required_topology_generation: 4,
        }),
    );
    let waiting = std::future::poll_fn(|cx| {
        let polled = std::future::Future::poll(freeze.as_mut(), cx);
        std::task::Poll::Ready(polled.is_pending())
    });
    assert!(waiting.await, "the freeze waits for the open write");
    coordinator
        .publish_topology_inner(5, vec![route("new", 0, u64::MAX)], None)
        .unwrap();
    drop(write);

    let refusal = freeze.await.unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::FailedPrecondition, "{refusal}");
    assert!(refusal.message().contains("topology changed"), "{refusal}");
    assert!(coordinator.write_gate.try_read().is_ok());
    coordinator
        .reload_topology(6, vec![route("newer", 0, u64::MAX)], None)
        .unwrap();
}

/// A freeze granted while a reload has its new map built and not live yet:
/// the reload is refused, and the owner of the freeze still publishes the
/// next generation.
#[tokio::test]
async fn a_reload_overtaken_by_a_granted_freeze_is_refused() {
    let coordinator = CoordinatorServiceImpl::new(vec!["old".to_string()])
        .with_topology_generation(4)
        .with_hot_topology(vec![Some((0, u64::MAX))])
        .unwrap();
    let (grant, granted) = std::sync::mpsc::channel();
    let freezing = coordinator.clone();
    BEFORE_PUBLISH.set(Some(Box::new(move || {
        let mut freeze = SearchService::freeze_topology_writes(
            &freezing,
            Request::new(FreezeTopologyWritesRequest {
                collection: String::new(),
                required_topology_generation: 4,
            }),
        );
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let std::task::Poll::Ready(answer) = std::future::Future::poll(freeze.as_mut(), &mut cx)
        else {
            panic!("no write holds the freeze up");
        };
        grant.send(answer.unwrap().into_inner()).unwrap();
    })));

    let refusal = coordinator
        .reload_topology(5, vec![route("reloaded", 0, u64::MAX)], None)
        .expect_err("the freeze was granted before the map went live");
    assert!(refusal.contains("frozen writes"), "{refusal}");
    assert_eq!(coordinator.current_topology_generation(), 4);

    let published = crate::pb::PublishedTopologyShard {
        addr: "published:50051".into(),
        hash_hi: u64::MAX,
        slot_offset: Some(0),
        ..Default::default()
    };
    SearchService::publish_topology(
        &coordinator,
        Request::new(PublishTopologyRequest {
            cutover_token: granted.recv().unwrap().cutover_token,
            generation: 5,
            shards: vec![published],
            ..Default::default()
        }),
    )
    .await
    .expect("the owner of the freeze publishes the next generation");
    assert_eq!(coordinator.current_topology_generation(), 5);
    coordinator
        .reload_topology(6, vec![route("reloaded", 0, u64::MAX)], None)
        .expect("the published cutover is over");
}

/// A reload looks for a pending cutover while it holds the topology lock,
/// so that no freeze can be granted between that look and the new map.
#[test]
fn a_reload_checks_for_a_freeze_under_the_topology_lock() {
    let coordinator = CoordinatorServiceImpl::new(vec!["old".to_string()])
        .with_topology_generation(4)
        .with_hot_topology(vec![Some((0, u64::MAX))])
        .unwrap();
    let topology = coordinator.live_topology.clone().unwrap();
    let (seen, looked) = std::sync::mpsc::channel();
    AT_FREEZE_CHECK.set(Some(Box::new(move || {
        let held = matches!(
            topology.try_read(),
            Err(std::sync::TryLockError::WouldBlock)
        );
        seen.send(held).unwrap();
    })));

    coordinator
        .reload_topology(5, vec![route("new", 0, u64::MAX)], None)
        .unwrap();
    let held = looked.try_recv().expect("the reload looks for a freeze");
    assert!(held, "a freeze could read the topology during the check");
    assert_eq!(coordinator.current_topology_generation(), 5);
}

#[test]
fn stable_product_keys_route_deterministically() {
    let split = u64::MAX / 2;
    let coordinator = CoordinatorServiceImpl::new(vec!["a".to_string(), "b".to_string()])
        .with_topology_generation(9)
        .with_hot_topology(vec![Some((0, split)), Some((split + 1, u64::MAX))])
        .unwrap();
    let key = b"courtlistener:opinion:123/chunk:7";
    let expected = usize::from(stable_routing_hash(key) > split);
    assert_eq!(coordinator.route_stable_key(key), Ok((9, expected)));
    assert_eq!(coordinator.route_stable_key(key), Ok((9, expected)));
    assert!(coordinator
        .route_stable_key(b"")
        .unwrap_err()
        .contains("empty"));
}
