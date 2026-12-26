//! What a node said long ago, or says twice. The plane has heard more of it since,
//! and does not go back.

use super::*;

const NOW: u64 = 200;

fn on_a(rows: u64) -> ShardReplicaState {
    replica_state("s0", ShardReplicaRole::Primary, rows, 1, 0..=u64::MAX)
}

fn said(
    plane: &DurableControlPlane,
    lease: &NodeLease,
    number: u64,
    copy: ShardReplicaState,
) -> Result<(), tonic::Status> {
    let request = ReportShardRequest {
        collection: String::new(),
        node_id: lease.node_id.clone(),
        lease_token: lease.lease_token,
        number,
        replica: Some(copy),
    };
    plane.report(request, NOW)
}

fn done(
    plane: &DurableControlPlane,
    lease: &NodeLease,
    number: u64,
    (action_id, outputs): (u64, Vec<ShardReplicaState>),
) -> Result<(), tonic::Status> {
    let request = CompletePlacementActionRequest {
        collection: String::new(),
        node_id: lease.node_id.clone(),
        lease_token: lease.lease_token,
        number,
        action_id,
        outputs,
    };
    plane.complete_action(request, NOW)
}

fn rows(plane: &DurableControlPlane) -> Vec<u64> {
    let copies = plane.plan().unwrap().replicas;
    copies.iter().map(|copy| copy.rows).collect()
}

#[test]
fn a_report_that_another_one_has_overtaken_is_refused() {
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let a = register(&plane, "a", "http://a", "a", NOW);
    let b = register(&plane, "b", "http://b", "b", NOW);
    said(&plane, &a, 5, on_a(50)).unwrap();
    for late in [4, 5] {
        let refused = said(&plane, &a, late, on_a(40)).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Aborted);
        // A node takes that word for one about its own registration.
        assert!(!refused.message().contains("lease"), "{refused}");
    }
    assert_eq!(rows(&plane), [50]);
    // Another node counts for itself.
    let other = replica_state("s0", ShardReplicaRole::Replica, 50, 1, 0..=u64::MAX);
    said(&plane, &b, 1, other).unwrap();
    said(&plane, &a, 6, on_a(60)).unwrap();
    assert_eq!(rows(&plane), [60, 50]);
}

/// Nobody can tell when it was said.
#[test]
fn what_has_no_number_is_refused() {
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let a = register(&plane, "a", "http://a", "a", NOW);
    let refused = said(&plane, &a, 0, on_a(50)).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    let refused = done(&plane, &a, 0, (1, Vec::new())).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
}

/// The node can start again, and counts from the beginning then.
#[test]
fn a_node_that_registers_counts_anew() {
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let before = register(&plane, "a", "http://a", "a", NOW);
    said(&plane, &before, 5, on_a(50)).unwrap();
    let a = register(&plane, "a", "http://a", "a", NOW);
    said(&plane, &a, 1, on_a(60)).unwrap();
    let refused = said(&plane, &before, 6, on_a(50)).unwrap_err();
    assert!(refused.message().contains("lease"), "{refused}");
    assert_eq!(rows(&plane), [60]);
}

/// Taken, the report would bring a copy back that the node has removed, and the
/// plane would let another one go because of it.
#[test]
fn a_report_from_before_a_completed_action_is_refused() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 1,
        ..Default::default()
    });
    let [a, b] = ["a", "b"].map(|id| register(&plane, id, &format!("http://{id}"), id, NOW));
    said(&plane, &a, 1, on_a(50)).unwrap();
    let emptied = DrainNodeRequest {
        collection: String::new(),
        node_id: "a".into(),
        lease_token: a.lease_token,
    };
    plane.drain(emptied, NOW).unwrap();
    let action = || plane.reconcile(false, NOW).unwrap().0.actions.remove(0);
    let copy = action();
    stops_writes(&plane, "a", copy.action_id);
    let copied = replica_state("s0", ShardReplicaRole::Replica, 50, 1, 0..=u64::MAX);
    done(&plane, &b, 1, (copy.action_id, vec![copied])).unwrap();
    let removal = action();
    assert_eq!(removal.kind(), PlacementActionKind::DropReplica);
    let removed = || done(&plane, &a, 3, (removal.action_id, Vec::new()));
    removed().unwrap();
    let refused = said(&plane, &a, 2, on_a(50)).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Aborted);
    assert_eq!(rows(&plane), [50]);
    // The node can have missed the answer.
    removed().unwrap();
    // The same goes for an action that ended with a report since.
    let refused = done(&plane, &a, 3, (99, Vec::new())).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Aborted);
}

/// The plane can start again while a report is on its way.
#[test]
fn a_plane_that_starts_again_refuses_what_was_late_before() {
    let name = format!("control-late-reports-{}", std::process::id());
    let dir = std::env::temp_dir().join(name);
    std::fs::create_dir(&dir).unwrap();
    let open = || DurableControlPlane::open(dir.join("state.json"), ControlPolicy::default());
    let plane = open().unwrap();
    let a = register(&plane, "a", "http://a", "a", NOW);
    said(&plane, &a, 5, on_a(50)).unwrap();
    drop(plane);
    let plane = open().unwrap();
    let refused = said(&plane, &a, 4, on_a(40)).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Aborted);
    said(&plane, &a, 6, on_a(60)).unwrap();
    assert_eq!(rows(&plane), [60]);
    drop(plane);
    std::fs::remove_dir_all(&dir).unwrap();
}
