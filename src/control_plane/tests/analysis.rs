//! Shards that name the analyzers of the same text fields, one of them with
//! a field that none of its rows uses. A node reports that field as zeros,
//! and as unnamed when it has text of which no row names the analyzer.

use super::*;

const BOTH: &str = "00000000000000a5,00000000000000b7";
const BODY_ALONE: &str = "00000000000000a5,0000000000000000";
const NEITHER: &str = "0000000000000000,0000000000000000";
const OTHER_TITLE: &str = "00000000000000a5,00000000000000b8";
const UNNAMED_TITLE: &str = "00000000000000a5,unnamed";
const THREE_FIELDS: &str = "00000000000000a5,00000000000000b7,0000000000000000";
const MEBI: u64 = 1 << 20;
const HALF: u64 = u64::MAX / 2;

fn plane(policy: ControlPolicy) -> (DurableControlPlane, NodeLease) {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        compact_segments: u32::MAX,
        ..policy
    });
    let node = register(&plane, "a", "http://a", "az-a", 100);
    (plane, node)
}

fn analyzed(replica: ShardReplicaState, analysis: &str) -> ShardReplicaState {
    ShardReplicaState {
        analysis_fingerprint: analysis.into(),
        ..replica
    }
}

/// The action of `kind` that the plane plans, if it plans one.
fn planned(plane: &DurableControlPlane, kind: PlacementActionKind) -> Option<u64> {
    let (plan, _) = plane.reconcile(false, 100).unwrap();
    let action = plan.actions.iter().find(|a| a.kind == kind as i32);
    action.map(|action| action.action_id)
}

/// Split a shard that uses both fields into children with these analyzers.
fn split(children: [&str; 2]) -> Result<(), tonic::Status> {
    let (plane, node) = plane(ControlPolicy {
        replication_factor: 1,
        split_rows: 100,
        ..Default::default()
    });
    let parent = ShardReplicaState {
        slot_limit: Some(MEBI),
        ..replica_state("parent", ShardReplicaRole::Primary, 101, 1, 0..=u64::MAX)
    };
    report_replica(&plane, &node, analyzed(parent, BOTH), 100);
    let action = planned(&plane, PlacementActionKind::SplitShard).expect("the shard is full");
    let child = |at: u64, analysis: &str| {
        let (lo, hi) = [(0, HALF), (HALF + 1, u64::MAX)][at as usize];
        let output = ShardReplicaState {
            slot_offset: (at + 1) * MEBI,
            slot_limit: Some((at + 2) * MEBI),
            ..action_output(&format!("child-{at}"), 8, lo, hi, 50 + at)
        };
        analyzed(output, analysis)
    };
    let outputs = vec![child(0, children[0]), child(1, children[1])];
    complete(&plane, &node, action, outputs, 100)
}

#[test]
fn a_split_completes_when_a_child_has_no_row_with_a_field() {
    for children in [[BODY_ALONE, BOTH], [BOTH, BODY_ALONE], [NEITHER, BOTH]] {
        let completed = split(children);
        completed.unwrap_or_else(|refused| panic!("{children:?}: {refused}"));
    }
}

#[test]
fn a_split_into_another_analyzer_is_refused() {
    for other in [OTHER_TITLE, UNNAMED_TITLE, THREE_FIELDS, ""] {
        for children in [[other, BOTH], [BOTH, other]] {
            let refused = split(children).expect_err(other);
            assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
            assert!(refused.message().contains("fingerprint"), "{refused}");
        }
    }
}

/// A replica that has not received the first row with a title yet stays a
/// copy, and one that has titles under another analyzer is none.
#[test]
fn a_replica_is_a_copy_while_its_titles_can_be_those_of_the_primary() {
    for (primary, analysis, copy) in [
        (BOTH, BODY_ALONE, true),
        (BOTH, OTHER_TITLE, false),
        (BOTH, UNNAMED_TITLE, false),
        (UNNAMED_TITLE, BODY_ALONE, true),
        (UNNAMED_TITLE, UNNAMED_TITLE, true),
        (UNNAMED_TITLE, BOTH, false),
    ] {
        let (plane, node) = plane(ControlPolicy {
            replication_factor: 2,
            ..Default::default()
        });
        let second = register(&plane, "b", "http://b", "az-b", 100);
        register(&plane, "c", "http://c", "az-c", 100);
        for (lease, role, analysis) in [
            (&node, ShardReplicaRole::Primary, primary),
            (&second, ShardReplicaRole::Replica, analysis),
        ] {
            let replica = replica_state("s0", role, 10, 1, 0..=u64::MAX);
            report_replica(&plane, lease, analyzed(replica, analysis), 100);
        }
        let copies = planned(&plane, PlacementActionKind::CopyReplica);
        assert_eq!(copies.is_none(), copy, "{primary} {analysis}");
        let (_, routes) = plane.topology_routes().unwrap();
        assert_eq!(routes[0].replica.is_some(), copy, "{primary} {analysis}");
    }
}

/// Report half of the hash range as a small shard under `analysis`.
fn report_half(plane: &DurableControlPlane, node: &NodeLease, name: &str, analysis: &str) {
    let range = if name == "left" {
        0..=HALF
    } else {
        HALF + 1..=u64::MAX
    };
    let replica = replica_state(name, ShardReplicaRole::Primary, 10, 1, range);
    report_replica(plane, node, analyzed(replica, analysis), 100);
}

/// Two shards small enough for a merge, the first without a title.
fn small_shards(right: &str) -> (DurableControlPlane, NodeLease) {
    let (plane, node) = plane(ControlPolicy {
        replication_factor: 1,
        split_rows: u64::MAX,
        merge_rows: 100,
        ..Default::default()
    });
    report_half(&plane, &node, "left", BODY_ALONE);
    report_half(&plane, &node, "right", right);
    (plane, node)
}

/// Zeros can stand for text whose rows name no analyzer when the node does
/// not report that apart.
#[test]
fn a_merge_is_planned_only_for_shards_that_name_the_same_analyzers() {
    for (right, both) in [(BODY_ALONE, true), (BOTH, false)] {
        let (plane, _) = small_shards(right);
        let merge = planned(&plane, PlacementActionKind::MergeShards);
        assert_eq!(merge.is_some(), both, "{right}");
    }
}

/// Merge two shards without a title. The second reports `peer` once the
/// merge is planned, and the merged shard `output`.
fn merge(peer: &str, output: &str) -> Result<(), tonic::Status> {
    let (plane, node) = small_shards(BODY_ALONE);
    let action = planned(&plane, PlacementActionKind::MergeShards).expect("both are small");
    report_half(&plane, &node, "right", peer);
    let merged = action_output("merged", 8, 0, u64::MAX, 20);
    complete(&plane, &node, action, vec![analyzed(merged, output)], 100)
}

#[test]
fn a_merge_completes_when_one_side_got_its_first_title() {
    merge(BOTH, BOTH).unwrap();
    merge(BODY_ALONE, BODY_ALONE).unwrap();
}

/// The first shard uses no title, so it does not tell them apart.
#[test]
fn a_merge_under_another_analyzer_than_one_side_is_refused() {
    let refused = merge(BOTH, OTHER_TITLE).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
}
