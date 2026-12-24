//! Copies of a replaced shard that other nodes still hold: the plane lists
//! their removal once nothing is routed to them.

use super::replaced::{
    action_of, assert_refused, children, parent, planning, shards_and_routes, HALF,
};
use super::*;
use crate::pb::PlacementAction;

/// Policy for a shard with a copy that is over the split size.
fn splitting() -> ControlPolicy {
    ControlPolicy {
        replication_factor: 2,
        split_rows: 100,
        ..Default::default()
    }
}

/// The removals the plane lists of copies of `shard`.
fn drops_of(plane: &DurableControlPlane, shard: &str) -> Vec<PlacementAction> {
    let (plan, _) = plane.reconcile(false, 100).unwrap();
    let kind = PlacementActionKind::DropReplica as i32;
    let of_shard = |action: &PlacementAction| action.kind == kind && action.shard_id == shard;
    plan.actions.into_iter().filter(of_shard).collect()
}

/// The one removal listed of a copy of `shard`, which `node` has to do.
fn the_drop(plane: &DurableControlPlane, shard: &str, node: &NodeLease) -> PlacementAction {
    let drops = drops_of(plane, shard);
    let [drop] = drops.as_slice() else {
        panic!("one removal of {shard:?}: {drops:?}");
    };
    assert_eq!(drop.target_node_id, node.node_id);
    drop.clone()
}

#[test]
fn the_copy_of_a_split_shard_is_dropped() {
    let (plane, [a, b]) = planning(splitting());
    report_replica(&plane, &a, parent(ShardReplicaRole::Primary), 100);
    report_replica(&plane, &b, parent(ShardReplicaRole::Replica), 100);
    let split = action_of(&plane, PlacementActionKind::SplitShard);
    assert!(drops_of(&plane, "parent").is_empty());
    let outputs = children(["left", "right"]).to_vec();
    complete(&plane, &a, split, outputs, 100).unwrap();
    let drop = the_drop(&plane, "parent", &b);
    // Until its next tick the node goes on to report the copy.
    assert_refused(&plane, &b, parent(ShardReplicaRole::Replica));
    let output = vec![parent(ShardReplicaRole::Replica)];
    let refused = complete(&plane, &b, drop.action_id, output, 100).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    complete(&plane, &b, drop.action_id, Vec::new(), 100).unwrap();
    assert!(drops_of(&plane, "parent").is_empty());
}

/// No node has reported such a copy, and no later step can finish it.
#[test]
fn a_copy_that_was_on_its_way_is_dropped() {
    let (plane, [a, b]) = planning(splitting());
    report_replica(&plane, &a, parent(ShardReplicaRole::Primary), 100);
    report_replica(&plane, &b, parent(ShardReplicaRole::Replica), 100);
    let split = action_of(&plane, PlacementActionKind::SplitShard);
    // The plane has the lost copy made on a third node, the first by name.
    let third = register(&plane, "a third", "http://third", "third", 100);
    let behind = ShardReplicaState {
        ready: false,
        ..parent(ShardReplicaRole::Replica)
    };
    report_replica(&plane, &b, behind, 100);
    let copy = action_of(&plane, PlacementActionKind::CopyReplica);
    let outputs = children(["left", "right"]).to_vec();
    complete(&plane, &a, split, outputs, 100).unwrap();
    let drops = drops_of(&plane, "parent");
    let nodes: Vec<_> = drops.iter().map(|drop| &drop.target_node_id).collect();
    assert_eq!(nodes, [&third.node_id, &b.node_id]);
    // The node can have been done with it at that moment.
    let copied = vec![parent(ShardReplicaRole::Replica)];
    let late = complete(&plane, &third, copy, copied, 100).unwrap_err();
    assert_eq!(late.code(), tonic::Code::NotFound);
    assert_eq!(shards_and_routes(&plane).0, ["left", "right"]);
}

/// The merge runs on the node of the lower shard. The other source is on
/// another node.
#[test]
fn the_sources_of_a_merge_on_other_nodes_are_dropped() {
    let (plane, [a, b]) = planning(ControlPolicy {
        replication_factor: 1,
        merge_rows: 100,
        ..Default::default()
    });
    let half = |id, range| replica_state(id, ShardReplicaRole::Primary, 10, 1, range);
    report_replica(&plane, &a, half("left", 0..=HALF), 100);
    report_replica(&plane, &b, half("right", HALF + 1..=u64::MAX), 100);
    let merge = action_of(&plane, PlacementActionKind::MergeShards);
    let merged = action_output("merged", 8, 0, u64::MAX, 20);
    complete(&plane, &a, merge, vec![merged], 100).unwrap();
    the_drop(&plane, "right", &b);
    assert!(drops_of(&plane, "left").is_empty());
}

/// The name belongs to the output now. A removal could reach a copy of that.
#[test]
fn a_copy_whose_name_lives_on_is_not_dropped() {
    let (plane, [a, b]) = planning(splitting());
    report_replica(&plane, &a, parent(ShardReplicaRole::Primary), 100);
    report_replica(&plane, &b, parent(ShardReplicaRole::Replica), 100);
    let split = action_of(&plane, PlacementActionKind::SplitShard);
    let outputs = children(["parent", "right"]).to_vec();
    complete(&plane, &a, split, outputs, 100).unwrap();
    assert!(drops_of(&plane, "parent").is_empty());
}

/// The node was away when the removal was due, and its copy can be one of the
/// new shard when it comes back.
#[test]
fn a_removal_ends_when_its_name_is_given_again() {
    let (plane, [a, b]) = planning(ControlPolicy {
        replication_factor: 1,
        split_rows: 100,
        merge_rows: 1_000,
        ..Default::default()
    });
    report_replica(&plane, &a, parent(ShardReplicaRole::Primary), 100);
    report_replica(&plane, &b, parent(ShardReplicaRole::Replica), 100);
    let split = action_of(&plane, PlacementActionKind::SplitShard);
    let outputs = children(["left", "right"]).to_vec();
    complete(&plane, &a, split, outputs, 100).unwrap();
    the_drop(&plane, "parent", &b);
    let merge = action_of(&plane, PlacementActionKind::MergeShards);
    let merged = action_output("parent", 9, 0, u64::MAX, 101);
    complete(&plane, &a, merge, vec![merged.clone()], 100).unwrap();
    assert!(drops_of(&plane, "parent").is_empty());
    // It is all that the first one was, but for the generation.
    assert_refused(&plane, &b, parent(ShardReplicaRole::Replica));
    report_replica(&plane, &a, merged, 100);
}

/// The plane can stop between the split and what follows from it.
#[test]
fn a_plane_that_starts_again_after_a_split_goes_on_from_it() {
    let name = format!("control-after-a-split-{}", std::process::id());
    let dir = std::env::temp_dir().join(name);
    let open = || DurableControlPlane::open(dir.join("state.json"), splitting()).unwrap();
    let plane = open();
    let [a, b] = ["a", "b"].map(|id| register(&plane, id, &format!("http://{id}"), id, 100));
    report_replica(&plane, &a, parent(ShardReplicaRole::Primary), 100);
    report_replica(&plane, &b, parent(ShardReplicaRole::Replica), 100);
    let split = action_of(&plane, PlacementActionKind::SplitShard);
    let outputs = children(["left", "right"]).to_vec();
    complete(&plane, &a, split, outputs, 100).unwrap();
    drop(plane);
    let plane = open();
    assert_refused(&plane, &a, parent(ShardReplicaRole::Primary));
    the_drop(&plane, "parent", &b);
    assert_eq!(shards_and_routes(&plane).1, 2);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The upper half of the hash space on the node of `lease`. While it is not
/// `ready`, no topology is complete, and the last one stays.
fn report_upper_half(plane: &DurableControlPlane, lease: &NodeLease, ready: bool) {
    let range = HALF + 1..=u64::MAX;
    let upper = ShardReplicaState {
        slot_offset: 8 << 20,
        slot_limit: Some(9 << 20),
        ready,
        ..replica_state("upper", ShardReplicaRole::Primary, 1_000, 1, range)
    };
    report_replica(plane, lease, upper, 100);
}

/// The two quarters below it, on the ids that a split gets behind it.
fn quarters(names: [&str; 2]) -> [ShardReplicaState; 2] {
    let mut quarters = children(names);
    (quarters[0].hash_hi, quarters[1].hash_lo) = (HALF / 2, HALF / 2 + 1);
    quarters[1].hash_hi = HALF;
    for (quarter, at) in quarters.iter_mut().zip(9..) {
        quarter.slot_offset = at << 20;
        quarter.slot_limit = Some((at + 1) << 20);
    }
    quarters
}

/// The children cannot be routed to while another part of the hash space has
/// no shard. The copy answers for the source until then.
#[test]
fn a_replica_that_is_still_routed_to_is_not_dropped() {
    let (plane, [a, b]) = planning(ControlPolicy {
        merge_rows: 0,
        ..splitting()
    });
    let c = register(&plane, "c", "http://c", "c", 100);
    let lower = |role| ShardReplicaState {
        hash_hi: HALF,
        ..parent(role)
    };
    report_replica(&plane, &a, lower(ShardReplicaRole::Primary), 100);
    report_replica(&plane, &b, lower(ShardReplicaRole::Replica), 100);
    report_upper_half(&plane, &c, true);
    let (plan, _) = plane.reconcile(false, 100).unwrap();
    let routes: Vec<_> = plan.topology.iter().map(|route| &route.replica).collect();
    assert_eq!(routes, ["http://b", ""]);
    let actions = plan.actions.iter();
    let split = actions
        .filter(|action| action.shard_id == "parent")
        .find(|action| action.kind == PlacementActionKind::SplitShard as i32)
        .expect("the split of the lower half");

    report_upper_half(&plane, &c, false);
    let outputs = quarters(["left", "right"]).to_vec();
    complete(&plane, &a, split.action_id, outputs, 100).unwrap();
    assert!(drops_of(&plane, "parent").is_empty());
    report_upper_half(&plane, &c, true);
    the_drop(&plane, "parent", &b);
}

/// The same for the primary of a merged shard.
#[test]
fn a_source_of_a_merge_that_is_still_routed_to_is_not_dropped() {
    let (plane, [a, b]) = planning(ControlPolicy {
        replication_factor: 1,
        split_rows: u64::MAX,
        merge_rows: 500,
        ..Default::default()
    });
    let c = register(&plane, "c", "http://c", "c", 100);
    let [left, right] = quarters(["left", "right"]);
    report_replica(&plane, &a, left, 100);
    report_replica(&plane, &b, right, 100);
    report_upper_half(&plane, &c, true);
    let merge = action_of(&plane, PlacementActionKind::MergeShards);
    report_upper_half(&plane, &c, false);
    let merged = action_output("merged", 9, 0, HALF, 101);
    complete(&plane, &a, merge, vec![merged], 100).unwrap();
    assert!(drops_of(&plane, "right").is_empty());
    report_upper_half(&plane, &c, true);
    the_drop(&plane, "right", &b);
}
