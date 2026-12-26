//! Copies of a replaced shard that other nodes still hold: the plane lists
//! their removal once nothing is routed to them.

use super::replaced::{
    action_of, assert_refused, children, parent, planning, shards_and_routes, HALF,
};
use super::*;
use crate::pb::PlacementAction;

/// Policy for a shard with a copy that is over the split size.
pub(super) fn splitting() -> ControlPolicy {
    ControlPolicy {
        replication_factor: 2,
        split_rows: 100,
        ..Default::default()
    }
}

/// The removals the plane lists of copies of `shard`.
pub(super) fn drops_of(plane: &DurableControlPlane, shard: &str) -> Vec<PlacementAction> {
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

/// The other node has done the copies that the plane lists of `outputs`.
fn copy_again(plane: &DurableControlPlane, node: &NodeLease, outputs: &[ShardReplicaState]) {
    let (plan, _) = plane.reconcile(false, 100).unwrap();
    for output in outputs {
        let kind = PlacementActionKind::CopyReplica as i32;
        let mut copies = plan.actions.iter().filter(|action| action.kind == kind);
        let copy = copies.find(|action| action.shard_id == output.shard_id);
        let copied = ShardReplicaState {
            role: ShardReplicaRole::Replica as i32,
            ..output.clone()
        };
        let action = copy.expect("the plane lists the copy").action_id;
        complete(plane, node, action, vec![copied], 100).unwrap();
    }
}

/// The outputs of a split are on one node at first, and the copy that the
/// source has left is the only other one of their rows.
#[test]
fn the_copy_of_a_split_shard_stays_until_its_rows_are_copied_again() {
    let (plane, [a, b]) = planning(splitting());
    report_replica(&plane, &a, parent(ShardReplicaRole::Primary), 100);
    report_replica(&plane, &b, parent(ShardReplicaRole::Replica), 100);
    let split = action_of(&plane, PlacementActionKind::SplitShard);
    let [left, right] = children(["left", "right"]);
    let outputs = vec![left.clone(), right.clone()];
    complete(&plane, &a, split, outputs, 100).unwrap();
    assert!(drops_of(&plane, "parent").is_empty());
    copy_again(&plane, &b, &[left]);
    assert!(drops_of(&plane, "parent").is_empty(), "half of the rows");
    copy_again(&plane, &b, std::slice::from_ref(&right));
    // A copy counts while it is ready, and its node is there.
    let behind = ShardReplicaState {
        role: ShardReplicaRole::Replica as i32,
        ready: false,
        ..right
    };
    report_replica(&plane, &b, behind.clone(), 100);
    assert!(
        drops_of(&plane, "parent").is_empty(),
        "a copy that is behind"
    );
    let caught_up = ShardReplicaState {
        ready: true,
        ..behind
    };
    report_replica(&plane, &b, caught_up, 100);
    the_drop(&plane, "parent", &b);
}

/// The node of the outputs is lost before another one has copied them.
#[test]
fn the_copy_of_a_split_shard_outlives_the_node_of_its_outputs() {
    let (plane, [a, b]) = planning(splitting());
    report_replica(&plane, &a, parent(ShardReplicaRole::Primary), 100);
    report_replica(&plane, &b, parent(ShardReplicaRole::Replica), 100);
    let split = action_of(&plane, PlacementActionKind::SplitShard);
    let outputs = children(["left", "right"]).to_vec();
    complete(&plane, &a, split, outputs, 100).unwrap();
    let expired = b.expires_unix_ms;
    register(&plane, "b", "http://b", "b", expired);
    let (plan, _) = plane.reconcile(false, expired).unwrap();
    let kind = PlacementActionKind::DropReplica as i32;
    assert!(plan.actions.iter().all(|action| action.kind != kind));
}

/// The node of the outputs is lost while another one copies them: that copy
/// is the only one there is now, next to what the source has left.
#[test]
fn the_copy_of_a_split_shard_is_not_replaced_by_one_on_a_lost_node() {
    let (plane, [a, b]) = planning(splitting());
    report_replica(&plane, &a, parent(ShardReplicaRole::Primary), 100);
    report_replica(&plane, &b, parent(ShardReplicaRole::Replica), 100);
    let split = action_of(&plane, PlacementActionKind::SplitShard);
    let third = register(&plane, "a third", "http://third", "third", 100);
    let outputs = children(["left", "right"]);
    complete(&plane, &a, split, outputs.to_vec(), 100).unwrap();
    let (plan, _) = plane.reconcile(false, 100).unwrap();
    let lost = third.expires_unix_ms;
    register(&plane, "b", "http://b", "b", lost - 1);
    let third = register(&plane, "a third", "http://third", "third", lost - 1);
    for output in outputs {
        let mut copies = plan.actions.iter();
        let copy = copies.find(|action| action.shard_id == output.shard_id);
        let copy = copy.expect("the plane lists the copy");
        assert_eq!(copy.target_node_id, third.node_id);
        let copied = ShardReplicaState {
            role: ShardReplicaRole::Replica as i32,
            ..output
        };
        complete(&plane, &third, copy.action_id, vec![copied], lost).unwrap();
    }
    let (plan, _) = plane.reconcile(false, lost).unwrap();
    let kind = PlacementActionKind::DropReplica as i32;
    assert!(plan.actions.iter().all(|action| action.kind != kind));
}

#[test]
fn the_copy_of_a_split_shard_is_dropped() {
    let (plane, [a, b]) = planning(splitting());
    report_replica(&plane, &a, parent(ShardReplicaRole::Primary), 100);
    report_replica(&plane, &b, parent(ShardReplicaRole::Replica), 100);
    let split = action_of(&plane, PlacementActionKind::SplitShard);
    assert!(drops_of(&plane, "parent").is_empty());
    let outputs = children(["left", "right"]).to_vec();
    complete(&plane, &a, split, outputs.clone(), 100).unwrap();
    copy_again(&plane, &b, &outputs);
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
    complete(&plane, &a, split, outputs.clone(), 100).unwrap();
    assert!(drops_of(&plane, "parent").is_empty());
    copy_again(&plane, &third, &outputs);
    let drops = drops_of(&plane, "parent");
    let nodes: Vec<_> = drops.iter().map(|drop| &drop.target_node_id).collect();
    assert_eq!(nodes, [&third.node_id, &b.node_id]);
    // The node can have been done with it at that moment.
    let copied = vec![parent(ShardReplicaRole::Replica)];
    let late = complete(&plane, &third, copy, copied, 100).unwrap_err();
    assert_eq!(late.code(), tonic::Code::NotFound);
    let shards = shards_and_routes(&plane).0;
    assert_eq!(shards, ["left", "left", "right", "right"]);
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
    complete(&plane, &a, split, outputs.clone(), 100).unwrap();
    copy_again(&plane, &b, &outputs);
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
    complete(&plane, &a, split, outputs.clone(), 100).unwrap();
    drop(plane);
    let plane = open();
    assert_refused(&plane, &a, parent(ShardReplicaRole::Primary));
    assert!(drops_of(&plane, "parent").is_empty());
    copy_again(&plane, &b, &outputs);
    the_drop(&plane, "parent", &b);
    assert_eq!(shards_and_routes(&plane).1, 2);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The upper half of the hash space on the node of `lease`.
fn report_upper_half(plane: &DurableControlPlane, lease: &NodeLease) {
    let range = HALF + 1..=u64::MAX;
    let upper = ShardReplicaState {
        slot_offset: 8 << 20,
        slot_limit: Some(9 << 20),
        ..replica_state("upper", ShardReplicaRole::Primary, 1_000, 1, range)
    };
    report_replica(plane, lease, upper, 100);
}

/// No shard has the upper half from now on, so no topology is complete, and the
/// last one stays.
fn forget_upper_half(plane: &DurableControlPlane) {
    let mut state = plane.lock_state().unwrap();
    state.replicas.retain(|_, held| held.shard_id != "upper");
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
    report_upper_half(&plane, &c);
    let (plan, _) = plane.reconcile(false, 100).unwrap();
    let routes: Vec<_> = plan.topology.iter().map(|route| &route.replica).collect();
    assert_eq!(routes, ["http://b", ""]);
    let actions = plan.actions.iter();
    let split = actions
        .filter(|action| action.shard_id == "parent")
        .find(|action| action.kind == PlacementActionKind::SplitShard as i32)
        .expect("the split of the lower half");

    forget_upper_half(&plane);
    let outputs = quarters(["left", "right"]).to_vec();
    complete(&plane, &a, split.action_id, outputs.clone(), 100).unwrap();
    copy_again(&plane, &b, &outputs);
    assert!(drops_of(&plane, "parent").is_empty());
    report_upper_half(&plane, &c);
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
    report_upper_half(&plane, &c);
    let merge = action_of(&plane, PlacementActionKind::MergeShards);
    forget_upper_half(&plane);
    let merged = action_output("merged", 9, 0, HALF, 101);
    complete(&plane, &a, merge, vec![merged], 100).unwrap();
    assert!(drops_of(&plane, "right").is_empty());
    report_upper_half(&plane, &c);
    the_drop(&plane, "right", &b);
}
