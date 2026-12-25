//! The plane's routes carry each shard's first id into the live topology.

use super::*;
use crate::control_plane::persistence_tests::Directory;
use crate::coordinator::CoordinatorServiceImpl;

const FIRST_ID: u64 = 7_000;

fn policy() -> ControlPolicy {
    ControlPolicy {
        replication_factor: 1,
        ..Default::default()
    }
}

/// Report the one shard, whose ids start at `slot_offset`.
fn report_at(plane: &DurableControlPlane, lease: &NodeLease, slot_offset: u64, now: u64) {
    let replica = ShardReplicaState {
        slot_offset,
        ..replica_state("s0", ShardReplicaRole::Primary, 10, 1, 0..=u64::MAX)
    };
    report_replica(plane, lease, replica, now);
}

/// A coordinator at generation 1 of the shard at `http://a`, with the first
/// id its shard map states.
fn coordinator(slot_offset: Option<u64>) -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::new(vec!["http://a".into()])
        .with_topology_generation(1)
        .with_slot_offsets(vec![slot_offset])
        .unwrap()
        .with_hot_topology(vec![Some((0, u64::MAX))])
        .unwrap()
}

fn live(coordinator: &CoordinatorServiceImpl) -> (u64, Option<u64>) {
    let routes = coordinator.current_topology_routes();
    let generation = coordinator.current_topology_generation();
    (generation, routes[0].slot_offset)
}

/// A map without the first id takes no routed writes. The shard's own node
/// reports it under its lease, and the next generation has it.
#[test]
fn a_map_without_the_first_id_gets_it_from_the_report_of_the_shards_node() {
    let plane = DurableControlPlane::in_memory(policy());
    let coordinator = coordinator(None);
    let live_routes = coordinator.current_topology_routes();
    plane.bootstrap_topology(1, &live_routes).unwrap();
    let node = register(&plane, "a", "http://a", "az-a", 100);
    report_at(&plane, &node, FIRST_ID, 100);
    let control = ClusterControlService::new(plane.clone()).with_coordinator(coordinator.clone());
    control.publish_current_topology().unwrap();
    assert_eq!(live(&coordinator), (1, None));

    let (plan, changed) = plane.reconcile(false, 100).unwrap();
    assert!(changed);
    assert_eq!(plan.topology_generation, 2);
    control.publish_current_topology().unwrap();
    assert_eq!(live(&coordinator), (2, Some(FIRST_ID)));
    let (_, changed) = plane.reconcile(false, 100).unwrap();
    assert!(!changed, "the route has all it needs");
}

/// A plane that stored its routes before they had a first id, restarted next
/// to a coordinator whose map states it.
#[test]
fn a_stored_route_without_the_first_id_does_not_conflict_with_the_live_map() {
    let dir = Directory::new("first-ids");
    let path = dir.state();
    let plane = DurableControlPlane::open(&path, policy()).unwrap();
    let live_routes = coordinator(Some(FIRST_ID)).current_topology_routes();
    plane.bootstrap_topology(1, &live_routes).unwrap();
    drop(plane);
    let stored = std::fs::read_to_string(&path).unwrap();
    let mut stored: serde_json::Value = serde_json::from_str(&stored).unwrap();
    let route = stored["topology"]["routes"][0].as_object_mut().unwrap();
    assert_eq!(route.remove("slot_offset"), Some(FIRST_ID.into()));
    std::fs::write(&path, stored.to_string()).unwrap();

    let plane = DurableControlPlane::open(&path, policy()).unwrap();
    let coordinator = coordinator(Some(FIRST_ID));
    let control = ClusterControlService::new(plane.clone()).with_coordinator(coordinator.clone());
    control.publish_current_topology().unwrap();
    assert_eq!(live(&coordinator), (1, Some(FIRST_ID)));

    let node = register(&plane, "a", "http://a", "az-a", 100);
    report_at(&plane, &node, FIRST_ID, 100);
    let (_, changed) = plane.reconcile(false, 100).unwrap();
    assert!(changed);
    control.publish_current_topology().unwrap();
    assert_eq!(live(&coordinator), (2, Some(FIRST_ID)));
}

/// The two records name different shards at one address. Neither may win
/// silently.
#[test]
fn a_stored_route_with_another_first_id_conflicts_with_the_live_map() {
    let plane = DurableControlPlane::in_memory(policy());
    let stored = coordinator(Some(FIRST_ID)).current_topology_routes();
    plane.bootstrap_topology(1, &stored).unwrap();
    let coordinator = coordinator(Some(FIRST_ID + 1));
    let control = ClusterControlService::new(plane).with_coordinator(coordinator.clone());
    let refused = control.publish_current_topology().unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(refused.message().contains("conflicts"), "{refused:?}");
    assert_eq!(live(&coordinator), (1, Some(FIRST_ID + 1)));
}
