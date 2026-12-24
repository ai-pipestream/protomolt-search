//! A shard id names one set of documents: a split or merge retires the
//! ids it ends, and no later report, split child or merge output uses
//! one again. Each collection has an id made once, with its state.

use super::*;

const MEBI: u64 = 1 << 20;
const MIDPOINT: u64 = u64::MAX / 2;

fn merge_plane() -> (DurableControlPlane, NodeLease, u64) {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 1,
        split_rows: u64::MAX,
        merge_rows: 100,
        compact_segments: u32::MAX,
        compact_tombstone_ppm: 1_000_000,
        ..Default::default()
    });
    let node = register(&plane, "a", "http://a", "az-a", 100);
    let left = replica_state("left", ShardReplicaRole::Primary, 10, 1, 0..=MIDPOINT);
    report_replica(&plane, &node, left, 100);
    let right = replica_state(
        "right",
        ShardReplicaRole::Primary,
        20,
        1,
        MIDPOINT + 1..=u64::MAX,
    );
    report_replica(&plane, &node, right, 100);
    let (plan, _) = plane.reconcile(false, 100).unwrap();
    let action = plan
        .actions
        .iter()
        .find(|action| action.kind == PlacementActionKind::MergeShards as i32)
        .unwrap()
        .action_id;
    (plane, node, action)
}

fn merged(shard_id: &str) -> Vec<ShardReplicaState> {
    vec![action_output(shard_id, 8, 0, u64::MAX, 30)]
}

#[test]
fn a_merge_output_cannot_keep_an_input_id() {
    let (plane, node, action) = merge_plane();
    for name in ["left", "right"] {
        let error = complete(&plane, &node, action, merged(name), 100).unwrap_err();
        assert_eq!(error.code(), tonic::Code::AlreadyExists, "{error:?}");
        assert!(error.message().contains(name), "{error:?}");
    }
    complete(&plane, &node, action, merged("merged"), 100).unwrap();
    let plan = plane.plan().unwrap();
    assert_eq!(plan.retired_shard_ids, ["left", "right"]);
}

#[test]
fn a_retired_id_is_not_reported_again() {
    let (plane, node, action) = merge_plane();
    complete(&plane, &node, action, merged("merged"), 100).unwrap();
    let again = replica_state("left", ShardReplicaRole::Primary, 10, 1, 0..=MIDPOINT);
    let error = plane
        .report(
            ReportShardRequest {
                collection: String::new(),
                node_id: node.node_id.clone(),
                lease_token: node.lease_token,
                replica: Some(again),
            },
            101,
        )
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(
        error.message().contains("\"left\" was retired"),
        "{error:?}"
    );
    let plan = plane.plan().unwrap();
    let ids: Vec<_> = plan.replicas.iter().map(|r| r.shard_id.as_str()).collect();
    assert_eq!(ids, ["merged"]);
}

/// Split `parent` into children named `names`.
fn split(
    plane: &DurableControlPlane,
    node: &NodeLease,
    parent: &str,
    names: [&str; 2],
) -> Result<(), tonic::Status> {
    let (plan, _) = plane.reconcile(false, 100).unwrap();
    let action = plan
        .actions
        .iter()
        .find(|action| {
            action.kind == PlacementActionKind::SplitShard as i32 && action.shard_id == parent
        })
        .unwrap();
    let ranges: Vec<_> = action
        .child_slot_ranges
        .iter()
        .map(|range| (range.slot_offset, range.slot_limit))
        .collect();
    let child = |name: &str, lo, hi, rows, at: usize| ShardReplicaState {
        slot_offset: ranges[at].0,
        slot_limit: Some(ranges[at].1),
        ..action_output(name, 8, lo, hi, rows)
    };
    complete(
        plane,
        node,
        action.action_id,
        vec![
            child(names[0], 0, MIDPOINT, 50, 0),
            child(names[1], MIDPOINT + 1, u64::MAX, 51, 1),
        ],
        100,
    )
}

#[test]
fn a_split_child_takes_a_new_id() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 1,
        split_rows: 100,
        merge_rows: 0,
        compact_segments: u32::MAX,
        compact_tombstone_ppm: 1_000_000,
        ..Default::default()
    });
    let node = register(&plane, "a", "http://a", "az-a", 100);
    let parent = ShardReplicaState {
        slot_limit: Some(MEBI),
        ..replica_state("parent", ShardReplicaRole::Primary, 101, 1, 0..=u64::MAX)
    };
    report_replica(&plane, &node, parent, 100);
    // Retired earlier: a child must not take the name back.
    plane
        .lock_state()
        .unwrap()
        .retired_shard_ids
        .insert("old".into());
    for names in [["parent", "right"], ["old", "right"]] {
        let error = split(&plane, &node, "parent", names).unwrap_err();
        assert_eq!(error.code(), tonic::Code::AlreadyExists, "{error:?}");
        assert!(error.message().contains(names[0]), "{error:?}");
    }
    split(&plane, &node, "parent", ["left", "right"]).unwrap();
    assert_eq!(plane.plan().unwrap().retired_shard_ids, ["old", "parent"]);
}

#[test]
fn each_collection_state_has_its_own_id() {
    let one = DurableControlPlane::in_memory(ControlPolicy::default());
    let two = DurableControlPlane::in_memory(ControlPolicy::default());
    let id = one.plan().unwrap().collection_id;
    assert_eq!(id.len(), 32, "{id}");
    assert_ne!(id, two.plan().unwrap().collection_id);
    let lease = register(&one, "a", "http://a", "az-a", 1);
    assert_eq!(lease.collection_id, id);
}
