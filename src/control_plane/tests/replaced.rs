//! Reports of a shard that a split or a merge has replaced: one that was on
//! its way at that moment, and those of a node that still holds a copy.

use super::*;

const MEBI: u64 = 1 << 20;
const HALF: u64 = u64::MAX / 2;

fn planning(policy: ControlPolicy) -> (DurableControlPlane, [NodeLease; 2]) {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        compact_segments: u32::MAX,
        ..policy
    });
    let nodes = ["a", "b"].map(|id| register(&plane, id, &format!("http://{id}"), id, 100));
    (plane, nodes)
}

fn action_of(plane: &DurableControlPlane, kind: PlacementActionKind) -> u64 {
    let (plan, _) = plane.reconcile(false, 100).unwrap();
    let action = plan.actions.iter().find(|a| a.kind == kind as i32);
    action.expect("the plane plans it").action_id
}

fn assert_refused(plane: &DurableControlPlane, node: &NodeLease, late: ShardReplicaState) {
    let request = ReportShardRequest {
        collection: String::new(),
        node_id: node.node_id.clone(),
        lease_token: node.lease_token,
        replica: Some(late),
    };
    let refused = plane.report(request, 100).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(refused.message().contains("replaced"), "{refused}");
    // A node takes that word for one about its own registration.
    assert!(!refused.message().contains("lease"), "{refused}");
}

/// The shards on record, and how many routes are published over them.
fn shards_and_routes(plane: &DurableControlPlane) -> (Vec<String>, usize) {
    let (plan, _) = plane.reconcile(false, 100).unwrap();
    let mut shards: Vec<_> = plan.replicas.into_iter().map(|r| r.shard_id).collect();
    shards.sort();
    (shards, plan.topology.len())
}

#[test]
fn a_shard_that_was_split_does_not_come_back_by_a_late_report() {
    let (plane, [a, b]) = planning(ControlPolicy {
        replication_factor: 2,
        split_rows: 100,
        ..Default::default()
    });
    let parent = |role| ShardReplicaState {
        slot_limit: Some(MEBI),
        ..replica_state("parent", role, 101, 1, 0..=u64::MAX)
    };
    report_replica(&plane, &a, parent(ShardReplicaRole::Primary), 100);
    report_replica(&plane, &b, parent(ShardReplicaRole::Replica), 100);
    let split = action_of(&plane, PlacementActionKind::SplitShard);
    let children = [("left", 0, HALF, 50), ("right", HALF + 1, u64::MAX, 51)];
    let children = children.into_iter().zip(1..).map(|(child, at)| {
        let (id, lo, hi, rows) = child;
        ShardReplicaState {
            slot_offset: at * MEBI,
            slot_limit: Some((at + 1) * MEBI),
            ..action_output(id, 8, lo, hi, rows)
        }
    });
    complete(&plane, &a, split, children.collect(), 100).unwrap();
    let after = (vec!["left".to_string(), "right".to_string()], 2);
    assert_eq!(shards_and_routes(&plane), after);

    assert_refused(&plane, &a, parent(ShardReplicaRole::Primary));
    assert_refused(&plane, &b, parent(ShardReplicaRole::Replica));
    assert_eq!(shards_and_routes(&plane), after);
}

#[test]
fn a_shard_that_was_merged_does_not_come_back_by_a_late_report() {
    let (plane, [a, _]) = planning(ControlPolicy {
        replication_factor: 1,
        split_rows: u64::MAX,
        merge_rows: 100,
        ..Default::default()
    });
    let sources = [("left", 0..=HALF), ("right", HALF + 1..=u64::MAX)]
        .map(|(id, range)| replica_state(id, ShardReplicaRole::Primary, 10, 1, range));
    for source in &sources {
        report_replica(&plane, &a, source.clone(), 100);
    }
    let merge = action_of(&plane, PlacementActionKind::MergeShards);
    let merged = action_output("merged", 8, 0, u64::MAX, 20);
    complete(&plane, &a, merge, vec![merged], 100).unwrap();
    for source in sources {
        assert_refused(&plane, &a, source);
    }
    assert_eq!(shards_and_routes(&plane), (vec!["merged".to_string()], 1));
}

/// Each of the two covers the whole space, and a coordinator refuses a
/// topology that holds both.
#[test]
fn shards_that_overlap_are_not_published() {
    let (plane, [a, b]) = planning(ControlPolicy::default());
    report(&plane, &a, "s0", ShardReplicaRole::Primary, 10, 1, 100);
    let (first, _) = plane.reconcile(false, 100).unwrap();
    report(&plane, &b, "s1", ShardReplicaRole::Primary, 10, 1, 100);
    let (then, changed) = plane.reconcile(false, 100).unwrap();
    assert_eq!((then.topology, changed), (first.topology, false));
}

/// A copy may lag behind its shard, such as a replica that has not followed
/// a compaction yet, and so may a shard whose neighbor was compacted.
#[test]
fn an_older_copy_or_neighbor_is_not_a_replaced_shard() {
    let (low, high) = (0..=HALF, HALF + 1..=u64::MAX);
    for (newer, older) in [(low.clone(), high.clone()), (high, low)] {
        let (plane, [a, b]) = planning(ControlPolicy::default());
        let newer = |generation, role| ShardReplicaState {
            generation,
            ..replica_state("newer", role, 10, 1, newer.clone())
        };
        report_replica(&plane, &a, newer(8, ShardReplicaRole::Primary), 100);
        report_replica(&plane, &b, newer(7, ShardReplicaRole::Replica), 100);
        let older = replica_state("older", ShardReplicaRole::Primary, 10, 1, older);
        report_replica(&plane, &b, older, 100);
        assert_eq!(shards_and_routes(&plane).0, ["newer", "newer", "older"]);
    }
}
