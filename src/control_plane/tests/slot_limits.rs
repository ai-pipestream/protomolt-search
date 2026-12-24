//! The plane keeps a shard's reported slot limit and fails a report whose
//! limit cannot hold the shard.

use super::*;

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
