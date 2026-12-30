//! Two shards under one name: the plane mixes no rows of theirs and removes none.

use super::leftover_copies::{drops_of, splitting};
use super::replaced::{action_of, children, parent, planning};
use super::*;
use crate::pb::ClusterPlan;

/// `copy`, of the shard that began with the log `first`.
fn begun(first: &str, copy: ShardReplicaState) -> ShardReplicaState {
    ShardReplicaState {
        first_log_id: Some(first.into()),
        ..copy
    }
}

const PRIMARY: ShardReplicaRole = ShardReplicaRole::Primary;
const REPLICA: ShardReplicaRole = ShardReplicaRole::Replica;

/// The copy that was away and has the rows of before. Its node comes before `b` in
/// every order of names.
fn of_before(plane: &DurableControlPlane) -> NodeLease {
    let node = register(plane, "aa", "http://aa", "aa", 100);
    report_replica(plane, &node, begun("old", parent(REPLICA)), 100);
    node
}

fn plan_of(plane: &DurableControlPlane) -> ClusterPlan {
    plane.reconcile(false, 100).unwrap().0
}

fn reasons_with(plan: &ClusterPlan, part: &str) -> usize {
    let refused = plan.refused_actions.iter();
    refused.filter(|it| it.reason.contains(part)).count()
}

/// What the plan says of the copy on `aa`.
const NAMED: &str = "node \"aa\" has 101 rows of another shard";

#[test]
fn a_copy_with_rows_of_another_shard_is_in_no_route_and_counts_for_nothing() {
    let (plane, [a, b]) = planning(splitting());
    report_replica(&plane, &a, begun("new", parent(PRIMARY)), 100);
    of_before(&plane);
    let plan = plan_of(&plane);
    assert_eq!(plan.topology[0].replica, "");
    // Two copies are wanted, and that one is none. Its node gets none either.
    let [copy] = plan.actions.as_slice() else {
        panic!("one copy: {:?}", plan.actions);
    };
    assert_eq!(copy.kind(), PlacementActionKind::CopyReplica);
    assert_eq!(copy.target_node_id, "b");
    let copied = vec![begun("new", parent(REPLICA))];
    complete(&plane, &b, copy.action_id, copied, 100).unwrap();
    let plan = plan_of(&plane);
    assert_eq!(plan.topology[0].replica, "http://b");
    // It would be split without the other one.
    assert_eq!(plan.actions, vec![]);
    assert_eq!(reasons_with(&plan, NAMED), 1);
    // An operator gives the copy up, and all goes on.
    let gone = ShardReplicaState {
        ready: false,
        removed: true,
        given_up: true,
        ..begun("old", parent(REPLICA))
    };
    let aa = register(&plane, "aa", "http://aa", "aa", 100);
    report_replica(&plane, &aa, gone, 100);
    action_of(&plane, PlacementActionKind::SplitShard);
    assert_eq!(reasons_with(&plan_of(&plane), "another shard"), 0);
}

/// Nobody has a copy of a primary that can have begun anew, so its node is about to
/// close it. A copy made of it now would make it the one that counts.
#[test]
fn a_primary_that_may_give_way_gets_no_copy_and_is_not_mixed_with_the_other() {
    let (plane, [a, _b]) = planning(splitting());
    let primary = ShardReplicaState {
        configured: true,
        rows: 3,
        ..begun("new", parent(PRIMARY))
    };
    report_replica(&plane, &a, primary.clone(), 100);
    of_before(&plane);
    let plan = plan_of(&plane);
    assert_eq!(plan.actions, vec![]);
    assert_eq!(plan.topology[0].replica, "");
    // Its node has closed it, and searches go to the one with the rows.
    let closed = ShardReplicaState {
        ready: false,
        closed: "began anew".into(),
        ..primary
    };
    report_replica(&plane, &a, closed, 100);
    let plan = plan_of(&plane);
    assert_eq!(plan.topology[0].replica, "http://aa");
    assert_eq!(reasons_with(&plan, "another shard"), 0);
    // An operator says that the other one counts. The rows that this one took are still
    // there, and nobody forgets them.
    let request = crate::pb::ForcePromoteReplicaRequest {
        shard_id: "parent".into(),
        node_id: "aa".into(),
        accept_record_loss: true,
        ..Default::default()
    };
    plane.force_promote(request, 100).unwrap();
    let named = "node \"a\" has 3 rows of another shard";
    assert_eq!(reasons_with(&plan_of(&plane), named), 1);
}

/// Once another node has rows of the primary, that one goes on, and gets the copies that
/// it lacks. A copy that is still without rows, or gone, says nothing about it.
#[test]
fn a_primary_with_a_copy_does_not_give_way() {
    let policy = ControlPolicy {
        replication_factor: 3,
        ..splitting()
    };
    for (rows, removed, target) in [(3, false, Some("c")), (0, false, None), (3, true, None)] {
        let (plane, [a, b]) = planning(policy.clone());
        let primary = ShardReplicaState {
            configured: true,
            rows: 3,
            ..begun("new", parent(PRIMARY))
        };
        report_replica(&plane, &a, primary, 100);
        let copy = ShardReplicaState {
            rows,
            ready: rows > 0 && !removed,
            removed,
            ..begun("new", parent(REPLICA))
        };
        report_replica(&plane, &b, copy, 100);
        of_before(&plane);
        // Without a third node, the plan says why the one of before is no copy.
        let why = "too few copies, and no other active node is there to take one; the one on \
                   node \"aa\" has rows of another shard";
        let is_said = reasons_with(&plan_of(&plane), why);
        assert_eq!(is_said, usize::from(target.is_some()));
        register(&plane, "c", "http://c", "c", 100);
        let plan = plan_of(&plane);
        let mut actions = plan.actions.iter();
        let named = |target| actions.any(|it| it.target_node_id == target);
        assert_eq!(target.is_some_and(named), target.is_some(), "{plan:?}");
        assert_eq!(
            plan.actions.len(),
            usize::from(target.is_some()),
            "{plan:?}"
        );
    }
}

/// The split was under way when the copy came back, so it takes the name away. The copy
/// is no leftover of what was split. An output can have the name as well.
#[test]
fn a_split_leaves_a_copy_with_rows_of_another_shard_alone() {
    for names in [["left", "right"], ["parent", "right"]] {
        let (plane, [a, b]) = planning(splitting());
        report_replica(&plane, &a, begun("new", parent(PRIMARY)), 100);
        report_replica(&plane, &b, begun("new", parent(REPLICA)), 100);
        let split = action_of(&plane, PlacementActionKind::SplitShard);
        let aa = of_before(&plane);
        let outputs = children(names);
        complete(&plane, &a, split, outputs.to_vec(), 100).unwrap();
        for output in outputs {
            let copy = ShardReplicaState {
                role: REPLICA as i32,
                ..output
            };
            report_replica(&plane, &b, copy, 100);
        }
        let drops = drops_of(&plane, "parent");
        let is_split = names[0] != "parent";
        let dropped: Vec<_> = drops.iter().map(|it| it.target_node_id.as_str()).collect();
        assert_eq!(dropped, if is_split { vec!["b"] } else { vec![] });
        let plan = plan_of(&plane);
        assert_eq!(reasons_with(&plan, NAMED), 1);
        assert_eq!(reasons_with(&plan, "has been split or merged since"), 1);
        if is_split {
            let gone = ShardReplicaState {
                ready: false,
                removed: true,
                given_up: true,
                ..parent(REPLICA)
            };
            report_replica(&plane, &aa, gone.clone(), 100);
            assert_eq!(reasons_with(&plan_of(&plane), "another shard"), 0);
            // The answer was lost, and the node says it again.
            report_replica(&plane, &aa, gone, 100);
        }
    }
}

/// The copies that a split has left go once its outputs are copied. One of another shard
/// under the name of an output is no such copy.
#[test]
fn a_leftover_stays_while_an_output_is_copied_in_name_only() {
    let (plane, [a, b]) = planning(splitting());
    report_replica(&plane, &a, begun("new", parent(PRIMARY)), 100);
    report_replica(&plane, &b, begun("new", parent(REPLICA)), 100);
    let split = action_of(&plane, PlacementActionKind::SplitShard);
    let outputs = children(["left", "right"]).map(|it| begun("of the output", it));
    complete(&plane, &a, split, outputs.to_vec(), 100).unwrap();
    for (first, is_dropped) in [("another", false), ("of the output", true)] {
        for output in &outputs {
            let copy = ShardReplicaState {
                role: REPLICA as i32,
                ..begun(first, output.clone())
            };
            report_replica(&plane, &b, copy, 100);
        }
        assert_eq!(!drops_of(&plane, "parent").is_empty(), is_dropped);
    }
}

#[test]
fn a_shard_whose_name_another_one_has_is_not_merged() {
    for other in ["new", "old"] {
        let (plane, [a, b]) = planning(ControlPolicy {
            merge_rows: 1_000,
            replication_factor: 1,
            ..Default::default()
        });
        for output in children(["left", "right"]) {
            report_replica(&plane, &a, begun("new", output), 100);
        }
        let [left, _] = children(["left", "right"]);
        let copy = ShardReplicaState {
            role: REPLICA as i32,
            ..begun(other, left)
        };
        report_replica(&plane, &b, copy, 100);
        let merge = PlacementActionKind::MergeShards;
        let merges = plan_of(&plane).actions.iter().any(|it| it.kind() == merge);
        assert_eq!(merges, other == "new");
    }
}

/// Two nodes with the shard in their configuration both begin it. The one that does not
/// lead has nothing that anybody could miss, so it holds nothing up. No search asks it.
#[test]
fn an_empty_copy_of_another_shard_holds_nothing_up() {
    let (plane, [a, b]) = planning(ControlPolicy {
        split_rows: 100,
        replication_factor: 1,
        ..Default::default()
    });
    report_replica(&plane, &a, begun("one", parent(PRIMARY)), 100);
    let empty = ShardReplicaState {
        rows: 0,
        configured: true,
        ..begun("other", parent(REPLICA))
    };
    report_replica(&plane, &b, empty, 100);
    let split = action_of(&plane, PlacementActionKind::SplitShard);
    let plan = plan_of(&plane);
    assert_eq!(plan.topology[0].replica, "");
    assert_eq!(plan.refused_actions, vec![]);
    let outputs = children(["left", "right"]).to_vec();
    complete(&plane, &a, split, outputs, 100).unwrap();
    assert_eq!(drops_of(&plane, "parent").len(), 1);
    assert_eq!(plan_of(&plane).refused_actions, vec![]);
}

/// Nor does it keep the one that leads from getting a copy on a third node.
#[test]
fn a_primary_beside_an_empty_one_of_its_name_gets_a_copy() {
    let (plane, [a, b]) = planning(splitting());
    let here = |first, rows, role| ShardReplicaState {
        rows,
        configured: true,
        ..begun(first, parent(role))
    };
    report_replica(&plane, &a, here("one", 5, PRIMARY), 100);
    report_replica(&plane, &b, here("other", 0, REPLICA), 100);
    register(&plane, "c", "http://c", "c", 100);
    let plan = plan_of(&plane);
    let [copy] = plan.actions.as_slice() else {
        panic!("one copy: {:?}", plan.actions);
    };
    assert_eq!(copy.kind(), PlacementActionKind::CopyReplica);
    assert_eq!(copy.target_node_id, "c");
}

/// A compaction makes the copies of its shard anew. The rows of the other one are not
/// in it, so the plane goes on knowing of them.
#[test]
fn a_compaction_does_not_forget_the_rows_of_another_shard() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 1,
        compact_segments: 2,
        ..Default::default()
    });
    let a = register(&plane, "a", "http://a", "a", 100);
    let primary = ShardReplicaState {
        immutable_segments: 2,
        ..begun("new", parent(PRIMARY))
    };
    report_replica(&plane, &a, primary.clone(), 100);
    of_before(&plane);
    let compact = action_of(&plane, PlacementActionKind::CompactShard);
    let output = ShardReplicaState {
        generation: 8,
        immutable_segments: 1,
        ..primary
    };
    complete(&plane, &a, compact, vec![output], 100).unwrap();
    assert_eq!(reasons_with(&plan_of(&plane), NAMED), 1);
}

/// A copy that was replaced goes only while another one of its shard is there.
#[test]
fn a_replaced_copy_stays_beside_one_of_another_shard() {
    let (plane, [a, b]) = planning(ControlPolicy::default());
    report_replica(&plane, &a, begun("new", parent(PRIMARY)), 100);
    let request = DrainNodeRequest {
        node_id: a.node_id.clone(),
        lease_token: a.lease_token,
        ..Default::default()
    };
    plane.drain(request, 100).unwrap();
    let copy = action_of(&plane, PlacementActionKind::CopyReplica);
    stops_writes(&plane, "a", copy);
    let copied = begun("new", parent(REPLICA));
    complete(&plane, &b, copy, vec![copied], 100).unwrap();
    assert_eq!(drops_of(&plane, "parent").len(), 1);
    // The new primary can have come back with another disk.
    register(&plane, "b", "http://b", "b", 100);
    of_before(&plane);
    assert_eq!(drops_of(&plane, "parent"), vec![]);
}

/// A copy from before the first log had a name states none. It is no copy of a primary
/// that has one, whichever of the two is there first.
#[test]
fn a_copy_from_before_the_names_is_not_mixed_with_a_shard_that_has_one() {
    for (first, second) in [("new", ""), ("", "new")] {
        let (plane, [a, b]) = planning(splitting());
        report_replica(&plane, &a, begun(first, parent(PRIMARY)), 100);
        let aa = register(&plane, "aa", "http://aa", "aa", 100);
        report_replica(&plane, &aa, begun(second, parent(REPLICA)), 100);
        let plan = plan_of(&plane);
        assert_eq!(plan.topology[0].replica, "", "{first:?}");
        let copy = action_of(&plane, PlacementActionKind::CopyReplica);
        let copied = vec![begun(first, parent(REPLICA))];
        complete(&plane, &b, copy, copied, 100).unwrap();
        let plan = plan_of(&plane);
        assert_eq!(plan.topology[0].replica, "http://b", "{first:?}");
        assert_eq!(reasons_with(&plan, NAMED), 1, "{first:?}");
        // It keeps its rows, and the shard is not split without them.
        assert_eq!(plan.actions, vec![], "{first:?}");
    }
}

/// The machines get the version with the names one after the other, before the plane or
/// after it. A copy whose node does not know the names stays in the route meanwhile, beside
/// a primary with a name and beside one from before them.
#[test]
fn an_upgrade_takes_no_copy_out_of_the_route() {
    let unsaid = |copy: ShardReplicaState| ShardReplicaState {
        first_log_id: None,
        ..copy
    };
    for name in ["new", ""] {
        for primary_is_first in [true, false] {
            let (plane, [a, b]) = planning(splitting());
            report_replica(&plane, &a, unsaid(parent(PRIMARY)), 100);
            report_replica(&plane, &b, unsaid(parent(REPLICA)), 100);
            let routed = || plan_of(&plane).topology[0].replica.clone();
            assert_eq!(routed(), "http://b");
            let named = |role| begun(name, parent(role));
            let mut steps = [(&a, named(PRIMARY)), (&b, named(REPLICA))];
            if !primary_is_first {
                steps.reverse();
            }
            for (node, copy) in steps {
                report_replica(&plane, node, copy, 100);
                assert_eq!(routed(), "http://b", "{name:?}, {primary_is_first}");
            }
        }
    }
}
