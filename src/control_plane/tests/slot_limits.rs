//! The plane keeps a shard's reported slot limit and fails a report whose
//! limit cannot hold the shard.

use super::*;
use crate::pb::ClusterPlan;

fn reported(slot_offset: u64, slot_limit: Option<u64>, rows: u64) -> ShardReplicaState {
    ShardReplicaState {
        slot_offset,
        slot_limit,
        ..replica_state("s0", ShardReplicaRole::Primary, rows, 1, 0..=u64::MAX)
    }
}

fn report_result(
    plane: &DurableControlPlane,
    lease: &NodeLease,
    replica: ShardReplicaState,
) -> Result<(), tonic::Status> {
    plane.report(
        ReportShardRequest {
            collection: String::new(),
            node_id: lease.node_id.clone(),
            lease_token: lease.lease_token,
            number: next_number(),
            replica: Some(replica),
        },
        2,
    )
}

#[test]
fn a_report_whose_limit_cannot_hold_the_shard_fails_by_name() {
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let lease = register(&plane, "a", "http://a:1", "rack-a", 1);
    for (replica, expected) in [
        (
            reported(100, Some(100), 0),
            "shard \"s0\": slot limit 100 is not above its slot offset 100",
        ),
        (
            reported(100, Some(150), 60),
            "shard \"s0\": it holds ids 100..160, past its slot limit 150",
        ),
    ] {
        let status = report_result(&plane, &lease, replica).unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status:?}");
        assert!(status.message().contains(expected), "{status:?}");
    }
    assert!(
        plane.plan().unwrap().replicas.is_empty(),
        "nothing was recorded"
    );
}

#[test]
fn the_plan_carries_the_reported_limit() {
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let lease = register(&plane, "a", "http://a:1", "rack-a", 1);
    report_result(&plane, &lease, reported(100, Some(160), 60)).unwrap();
    let plan = plane.plan().unwrap();
    assert_eq!(plan.replicas[0].slot_limit, Some(160));
    report_result(&plane, &lease, reported(100, None, 60)).unwrap();
    assert_eq!(plane.plan().unwrap().replicas[0].slot_limit, None);
}

#[test]
fn a_report_inside_another_shards_range_fails_and_copies_share_one() {
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let a = register(&plane, "a", "http://a:1", "rack-a", 1);
    let b = register(&plane, "b", "http://b:1", "rack-b", 1);
    report_result(&plane, &a, reported(0, Some(100), 10)).unwrap();
    let copy = ShardReplicaState {
        role: ShardReplicaRole::Replica as i32,
        ..reported(0, Some(100), 10)
    };
    report_result(&plane, &b, copy).unwrap();

    let inside = ShardReplicaState {
        shard_id: "s1".into(),
        ..reported(50, Some(150), 0)
    };
    let status = report_result(&plane, &b, inside).unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status:?}");
    assert!(
        status
            .message()
            .contains("shard \"s1\" starts at id 50, inside the range 0..100 of shard \"s0\""),
        "{status:?}"
    );
    let around = ShardReplicaState {
        shard_id: "s1".into(),
        ..reported(0, None, 0)
    };
    assert!(report_result(&plane, &b, around).is_err());
    assert_eq!(
        plane.plan().unwrap().replicas.len(),
        2,
        "nothing more recorded"
    );

    let next = ShardReplicaState {
        shard_id: "s1".into(),
        ..reported(100, Some(200), 0)
    };
    report_result(&plane, &b, next).unwrap();
    assert_eq!(plane.plan().unwrap().replicas.len(), 3);
}

fn splitting_plane() -> DurableControlPlane {
    DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 1,
        split_rows: 100,
        merge_rows: 0,
        compact_segments: u32::MAX,
        compact_tombstone_ppm: 1_000_000,
        ..Default::default()
    })
}

const MEBI: u64 = 1 << 20;

fn split_ranges(plan: &ClusterPlan, shard_id: &str) -> Vec<(u64, u64)> {
    plan.actions
        .iter()
        .find(|action| {
            action.kind == PlacementActionKind::SplitShard as i32 && action.shard_id == shard_id
        })
        .expect("split queued")
        .child_slot_ranges
        .iter()
        .map(|range| (range.slot_offset, range.slot_limit))
        .collect()
}

/// Two splits queued together get different ranges: the second is
/// placed above the first one's reservation, not on the same view.
#[test]
fn two_queued_splits_reserve_different_ranges() {
    let plane = splitting_plane();
    let lease = register(&plane, "a", "http://a:1", "rack-a", 1);
    let half = u64::MAX / 2;
    for (shard, offset, range) in [("s0", 0, 0..=half), ("s1", MEBI, half + 1..=u64::MAX)] {
        let state = ShardReplicaState {
            slot_offset: offset,
            slot_limit: Some(offset + MEBI),
            ..replica_state(shard, ShardReplicaRole::Primary, 101, 1, range)
        };
        report_result(&plane, &lease, state).unwrap();
    }
    let (plan, _) = plane.reconcile(false, 2).unwrap();
    assert_eq!(
        split_ranges(&plan, "s0"),
        [(2 * MEBI, 3 * MEBI), (3 * MEBI, 4 * MEBI)]
    );
    assert_eq!(
        split_ranges(&plan, "s1"),
        [(4 * MEBI, 5 * MEBI), (5 * MEBI, 6 * MEBI)]
    );
    // A later reconcile keeps both reservations as they were.
    let (again, _) = plane.reconcile(false, 2).unwrap();
    assert_eq!(split_ranges(&again, "s0"), split_ranges(&plan, "s0"));
    assert_eq!(split_ranges(&again, "s1"), split_ranges(&plan, "s1"));

    // A shard reporting inside a reservation is refused.
    let inside = ShardReplicaState {
        slot_offset: 2 * MEBI + 5,
        slot_limit: Some(2 * MEBI + 10),
        ..replica_state("s9", ShardReplicaRole::Primary, 0, 1, 0..=u64::MAX)
    };
    let status = report_result(&plane, &lease, inside).unwrap_err();
    assert!(
        status
            .message()
            .contains("inside the range 2097152..3145728 of child 0 of queued split"),
        "{status:?}"
    );
}

/// Completion fails children that are not on the reserved ranges.
#[test]
fn a_split_completed_on_other_ranges_is_refused() {
    let plane = splitting_plane();
    let lease = register(&plane, "a", "http://a:1", "rack-a", 1);
    let parent = ShardReplicaState {
        slot_limit: Some(MEBI),
        ..replica_state("p", ShardReplicaRole::Primary, 101, 1, 0..=u64::MAX)
    };
    report_result(&plane, &lease, parent).unwrap();
    let (plan, _) = plane.reconcile(false, 2).unwrap();
    let action = plan
        .actions
        .iter()
        .find(|action| action.kind == PlacementActionKind::SplitShard as i32)
        .unwrap()
        .clone();
    let half = u64::MAX / 2;
    let child = |id: &str, range: RangeInclusive<u64>, offset: u64| ShardReplicaState {
        generation: 8,
        slot_offset: offset,
        slot_limit: Some(offset + MEBI),
        ..replica_state(id, ShardReplicaRole::Primary, 50, 1, range)
    };
    let complete = |outputs| {
        plane.complete_action(
            CompletePlacementActionRequest {
                collection: String::new(),
                node_id: lease.node_id.clone(),
                lease_token: lease.lease_token,
                number: next_number(),
                action_id: action.action_id,
                outputs,
            },
            2,
        )
    };
    let shifted = vec![
        child("p-0", 0..=half, MEBI + 1),
        child("p-1", half + 1..=u64::MAX, 2 * MEBI + 1),
    ];
    let status = complete(shifted).unwrap_err();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status:?}");
    assert!(status.message().contains("reserved"), "{status:?}");
    let reserved = vec![
        child("p-0", 0..=half, MEBI),
        child("p-1", half + 1..=u64::MAX, 2 * MEBI),
    ];
    let mut short = reserved.clone();
    short[1].rows = 51;
    complete(short).unwrap();
}

/// A split that is due while a shard states no limit is not queued; the
/// plan names it with the shards that block it.
#[test]
fn a_split_without_limits_is_refused_in_the_plan() {
    let plane = splitting_plane();
    let lease = register(&plane, "a", "http://a:1", "rack-a", 1);
    let half = u64::MAX / 2;
    report_result(
        &plane,
        &lease,
        replica_state("s0", ShardReplicaRole::Primary, 101, 1, 0..=half),
    )
    .unwrap();
    let (plan, _) = plane.reconcile(false, 2).unwrap();
    assert!(plan.actions.is_empty(), "{:?}", plan.actions);
    let [refused] = plan.refused_actions.as_slice() else {
        panic!("{:?}", plan.refused_actions);
    };
    assert_eq!(refused.shard_id, "s0");
    assert_eq!(refused.kind, PlacementActionKind::SplitShard as i32);
    assert!(
        refused
            .reason
            .contains("shard(s) \"s0\" state no slot limit"),
        "{}",
        refused.reason
    );
}
