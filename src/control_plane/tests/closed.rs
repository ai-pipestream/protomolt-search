//! A copy the node could not open: reported by name, marked not ready
//! with the reason kept, and ready again once the node reports it open.

use super::*;

fn closed(shard: &str, reason: &str) -> ShardReplicaState {
    ShardReplicaState {
        shard_id: shard.into(),
        closed: reason.into(),
        ..Default::default()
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

fn state_of(plane: &DurableControlPlane, shard: &str) -> Option<(bool, String, u64)> {
    let plan = plane.plan().unwrap();
    let replica = plan.replicas.iter().find(|r| r.shard_id == shard)?;
    Some((replica.ready, replica.closed.clone(), replica.rows))
}

#[test]
fn a_closed_copy_is_not_ready_until_reported_open() {
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let lease = register(&plane, "a", "http://a:1", "rack-a", 1);
    report(&plane, &lease, "s0", ShardReplicaRole::Primary, 40, 1, 2);
    report_result(&plane, &lease, closed("s0", "damaged log")).unwrap();
    assert_eq!(
        state_of(&plane, "s0"),
        Some((false, "damaged log".into(), 40)),
        "the rest of the record is kept"
    );
    report(&plane, &lease, "s0", ShardReplicaRole::Primary, 40, 1, 2);
    assert_eq!(state_of(&plane, "s0"), Some((true, String::new(), 40)));
}

#[test]
fn a_closed_copy_the_plane_never_recorded_changes_nothing() {
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let lease = register(&plane, "a", "http://a:1", "rack-a", 1);
    report_result(&plane, &lease, closed("s9", "damaged log")).unwrap();
    assert_eq!(state_of(&plane, "s9"), None);
}

#[test]
fn a_closed_report_names_only_the_shard() {
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let lease = register(&plane, "a", "http://a:1", "rack-a", 1);
    report(&plane, &lease, "s0", ShardReplicaRole::Primary, 40, 1, 2);
    let with_rows = ShardReplicaState {
        rows: 3,
        ..closed("s0", "damaged log")
    };
    let error = report_result(&plane, &lease, with_rows).unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(
        error.message().contains("names only the shard"),
        "{error:?}"
    );
    assert_eq!(state_of(&plane, "s0"), Some((true, String::new(), 40)));
}

#[test]
fn an_action_output_cannot_be_closed() {
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let _lease = register(&plane, "a", "http://a:1", "rack-a", 1);
    let state = plane.lock_state().unwrap();
    let output = ShardReplicaState {
        closed: "damaged log".into(),
        ..replica_state("s0", ShardReplicaRole::Primary, 40, 1, 0..=u64::MAX)
    };
    let error = DurableControlPlane::checked_output(&state, "a", output).unwrap_err();
    assert!(error.message().contains("no closed reason"), "{error:?}");
}
