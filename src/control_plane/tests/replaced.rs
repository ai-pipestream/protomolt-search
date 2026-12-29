//! Reports of a shard that a split or a merge has replaced: one that was on
//! its way at that moment, and those of a node that still holds a copy.

use super::*;
use crate::control_plane::state::StoredReplica;

const MEBI: u64 = 1 << 20;
pub(super) const HALF: u64 = u64::MAX / 2;

pub(super) fn planning(policy: ControlPolicy) -> (DurableControlPlane, [NodeLease; 2]) {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        compact_segments: u32::MAX,
        ..policy
    });
    let nodes = ["a", "b"].map(|id| register(&plane, id, &format!("http://{id}"), id, 100));
    (plane, nodes)
}

pub(super) fn action_of(plane: &DurableControlPlane, kind: PlacementActionKind) -> u64 {
    let (plan, _) = plane.reconcile(false, 100).unwrap();
    let action = plan.actions.iter().find(|a| a.kind == kind as i32);
    action.expect("the plane plans it").action_id
}

pub(super) fn assert_refused(
    plane: &DurableControlPlane,
    node: &NodeLease,
    late: ShardReplicaState,
) {
    let request = ReportShardRequest {
        collection: String::new(),
        node_id: node.node_id.clone(),
        lease_token: node.lease_token,
        number: next_number(),
        replica: Some(late),
    };
    let refused = plane.report(request, 100).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(refused.message().contains("replaced"), "{refused}");
    // A node takes that word for one about its own registration.
    assert!(!refused.message().contains("lease"), "{refused}");
}

/// A shard that a policy with `split_rows` of 100 splits.
pub(super) fn parent(role: ShardReplicaRole) -> ShardReplicaState {
    ShardReplicaState {
        slot_limit: Some(MEBI),
        ..replica_state("parent", role, 101, 1, 0..=u64::MAX)
    }
}

/// Its children, on the ids that the plane reserves for them.
pub(super) fn children(names: [&str; 2]) -> [ShardReplicaState; 2] {
    let [left, right] = names;
    let child = |id, lo, hi, rows, at| ShardReplicaState {
        slot_offset: at * MEBI,
        slot_limit: Some((at + 1) * MEBI),
        ..action_output(id, 8, lo, hi, rows)
    };
    [
        child(left, 0, HALF, 50, 1),
        child(right, HALF + 1, u64::MAX, 51, 2),
    ]
}

/// The shards on record, and how many routes are published over them.
pub(super) fn shards_and_routes(plane: &DurableControlPlane) -> (Vec<String>, usize) {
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
    report_replica(&plane, &a, parent(ShardReplicaRole::Primary), 100);
    report_replica(&plane, &b, parent(ShardReplicaRole::Replica), 100);
    let split = action_of(&plane, PlacementActionKind::SplitShard);
    let children = children(["left", "right"]).to_vec();
    complete(&plane, &a, split, children, 100).unwrap();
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

/// The outputs take the name of a source, and its place on record. The late
/// report would put the small shard back over them.
#[test]
fn a_replaced_shard_whose_name_lives_on_does_not_come_back_either() {
    let (low, high) = (0..=HALF, HALF + 1..=u64::MAX);
    let halves = [("left", low), ("right", high)]
        .map(|(id, range)| replica_state(id, ShardReplicaRole::Primary, 10, 1, range));
    for name in ["left", "right"] {
        let (plane, [a, _]) = planning(ControlPolicy {
            replication_factor: 1,
            merge_rows: 100,
            ..Default::default()
        });
        for half in &halves {
            report_replica(&plane, &a, half.clone(), 100);
        }
        let merge = action_of(&plane, PlacementActionKind::MergeShards);
        let merged = action_output(name, 8, 0, u64::MAX, 20);
        complete(&plane, &a, merge, vec![merged.clone()], 100).unwrap();
        for late in halves.clone() {
            assert_refused(&plane, &a, late);
        }
        // Its own reports are taken.
        report_replica(&plane, &a, merged, 100);
        assert_eq!(shards_and_routes(&plane), (vec![name.to_string()], 1));
    }
}

#[test]
fn a_split_shard_whose_name_a_child_has_does_not_come_back() {
    let (plane, [a, _]) = planning(ControlPolicy {
        replication_factor: 1,
        split_rows: 100,
        ..Default::default()
    });
    let parent = parent(ShardReplicaRole::Primary);
    report_replica(&plane, &a, parent.clone(), 100);
    let split = action_of(&plane, PlacementActionKind::SplitShard);
    let children = children(["parent", "right"]);
    complete(&plane, &a, split, children.to_vec(), 100).unwrap();
    assert_refused(&plane, &a, parent.clone());
    // Its log can have been rewritten since the plane planned the split.
    let rewritten = ShardReplicaState {
        generation: 9,
        ..parent
    };
    assert_refused(&plane, &a, rewritten);
    for child in children {
        report_replica(&plane, &a, child, 100);
    }
    let after = (vec!["parent".to_string(), "right".to_string()], 2);
    assert_eq!(shards_and_routes(&plane), after);
}

/// A new shard starts at generation 0. No split and no merge has replaced the
/// lost one, so nothing else can hold its rows.
#[test]
fn a_shard_that_was_lost_is_built_again_under_another_name() {
    let whole = vec![("again", 0..=u64::MAX)];
    let halves = vec![("again-0", 0..=HALF), ("again-1", HALF + 1..=u64::MAX)];
    for built in [whole, halves] {
        let (plane, [a, _]) = planning(ControlPolicy::default());
        report(&plane, &a, "lost", ShardReplicaRole::Primary, 10, 1, 100);
        plane.reconcile(false, 100).unwrap();
        // The lease of the first node is over by then.
        let later = 1_000_000;
        let c = register(&plane, "c", "http://c", "c", later);
        for (id, range) in &built {
            let again = ShardReplicaState {
                generation: 0,
                slot_offset: MEBI + *range.start() / HALF * MEBI,
                ..replica_state(id, ShardReplicaRole::Primary, 10, 1, range.clone())
            };
            report_replica(&plane, &c, again, later);
        }
        let (plan, _) = plane.reconcile(false, later).unwrap();
        assert_eq!(plan.topology.len(), built.len());
        assert!(plan.topology.iter().all(|route| route.addr == "http://c"));
    }
}

/// Its children were lost, and it is built again from its source. Only a
/// report that could be one of the old shard is refused.
#[test]
fn a_shard_that_was_split_is_built_again_on_other_ids_or_for_another_range() {
    let old = parent(ShardReplicaRole::Primary);
    let other_ids = ShardReplicaState {
        slot_offset: 8 * MEBI,
        slot_limit: Some(9 * MEBI),
        generation: 0,
        ..old.clone()
    };
    for (hash_lo, hash_hi) in [(0, HALF), (HALF + 1, u64::MAX)] {
        let (plane, [a, _]) = planning(ControlPolicy {
            replication_factor: 1,
            split_rows: 100,
            ..Default::default()
        });
        report_replica(&plane, &a, old.clone(), 100);
        let split = action_of(&plane, PlacementActionKind::SplitShard);
        let outputs = children(["left", "right"]).to_vec();
        complete(&plane, &a, split, outputs, 100).unwrap();
        assert_refused(&plane, &a, old.clone());
        let half = ShardReplicaState {
            hash_lo,
            hash_hi,
            ..old.clone()
        };
        report_replica(&plane, &a, half, 100);
        report_replica(&plane, &a, other_ids.clone(), 100);
    }
}

/// The state file does not grow for ever.
#[test]
fn the_plane_forgets_the_oldest_of_many_replaced_shards() {
    let (plane, [a, _]) = planning(ControlPolicy::default());
    report(&plane, &a, "source", ShardReplicaRole::Primary, 10, 1, 100);
    let named = |i: u64| format!("s{i}");
    {
        let mut state = plane.lock_state().unwrap();
        let source = state.replicas.values().next().unwrap().clone();
        for i in 0..1_025 {
            let replaced = StoredReplica {
                shard_id: named(i),
                ..source.clone()
            };
            DurableControlPlane::replace_shard(&mut state, &replaced, "a", &[]);
        }
    }
    let late = |i| replica_state(&named(i), ShardReplicaRole::Primary, 10, 1, 0..=u64::MAX);
    assert_refused(&plane, &a, late(1));
    assert_refused(&plane, &a, late(1_024));
    report_replica(&plane, &a, late(0), 100);
}

/// Its node still reports the copy, and has yet to be told to remove it.
#[test]
fn the_plane_does_not_forget_a_replaced_shard_that_has_left_a_copy() {
    let (plane, [a, b]) = planning(ControlPolicy::default());
    report_replica(&plane, &a, parent(ShardReplicaRole::Primary), 100);
    report_replica(&plane, &b, parent(ShardReplicaRole::Replica), 100);
    {
        let mut state = plane.lock_state().unwrap();
        let source = state.replicas.values().next().unwrap().clone();
        DurableControlPlane::replace_shard(&mut state, &source, "a", &[]);
        for i in 0..1_025 {
            let replaced = StoredReplica {
                shard_id: format!("s{i}"),
                ..source.clone()
            };
            DurableControlPlane::replace_shard(&mut state, &replaced, "a", &[]);
        }
        assert_eq!(state.replaced.len(), 1_024);
    }
    assert_refused(&plane, &b, parent(ShardReplicaRole::Replica));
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

/// A copy left behind stands far above its source (source 0, a copy that the
/// plane is removing at 5). The plan states the highest of them, and the
/// outputs start above it: the split's at 6. A merge starts above every copy
/// of both its sources too: a copy of one part left at 9 puts it at 10. A shard that the
/// merge makes again under the old name, range and first id is so never at or
/// below the stated generation, also under a state restored from between the
/// split and the merge.
#[test]
fn outputs_start_above_every_copy_of_their_sources() {
    let (plane, [a, b]) = planning(ControlPolicy {
        replication_factor: 1,
        split_rows: 100,
        merge_rows: 1_000,
        ..Default::default()
    });
    let at = |role, generation| ShardReplicaState {
        generation,
        ..parent(role)
    };
    report_replica(&plane, &a, at(ShardReplicaRole::Primary, 0), 100);
    report_replica(&plane, &b, at(ShardReplicaRole::Replica, 0), 100);
    leave_behind(&plane, "parent", 5);
    let planned = |kind: PlacementActionKind| {
        let (plan, _) = plane.reconcile(false, 100).unwrap();
        let action = plan
            .actions
            .iter()
            .find(|it| it.kind == kind as i32)
            .cloned();
        (action.expect("the plane plans it"), plan)
    };
    let (split, _) = planned(PlacementActionKind::SplitShard);
    assert_eq!(split.target_generation, 6);
    let children = children(["left", "right"]).map(|it| ShardReplicaState {
        generation: 6,
        ..it
    });
    complete(&plane, &a, split.action_id, children.to_vec(), 100).unwrap();
    report_replica(
        &plane,
        &b,
        ShardReplicaState {
            role: ShardReplicaRole::Replica as i32,
            ..children[0].clone()
        },
        100,
    );
    leave_behind(&plane, "left", 9);
    let (merge, plan) = planned(PlacementActionKind::MergeShards);
    let stated = plan
        .replaced_shards
        .iter()
        .map(|it| (it.shard_id.as_str(), it.generation));
    assert_eq!(stated.collect::<Vec<_>>(), [("parent", 5)]);
    assert_eq!(merge.target_generation, 10);
}

/// The copy of `shard_id` at `b` stands at `generation`, and the plane is
/// removing it.
fn leave_behind(plane: &DurableControlPlane, shard_id: &str, generation: u64) {
    let mut state = plane.lock_state().unwrap();
    let copies = state.replicas.values_mut();
    for left in copies.filter(|it| it.node_id == "b" && it.shard_id == shard_id) {
        (left.generation, left.removed) = (generation, true);
    }
}
