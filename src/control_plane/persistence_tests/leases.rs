//! What a plane makes of the leases in its state when it starts again.

use super::*;
use crate::control_plane::state::StoredNodeState;

fn opened(dir: &Directory) -> DurableControlPlane {
    DurableControlPlane::open(dir.state(), ControlPolicy::default()).unwrap()
}

fn asking_for(node_id: &str, lease_ms: u64) -> RegisterNodeRequest {
    RegisterNodeRequest {
        lease_ms,
        ..registration(node_id)
    }
}

/// The plane does not know how long it was away, and a node can have asked for its lease
/// right before that. So each lease begins anew with its own length, whatever was left of
/// it. One that had ended stays ended.
#[test]
fn each_lease_begins_anew_with_a_restart() {
    let dir = Directory::new("leases-begin-anew");
    let plane = opened(&dir).with_a_still_clock();
    for (node_id, lease_ms) in [("a", 10_000), ("b", 60_000), ("c", 1_000)] {
        let asked = asking_for(node_id, lease_ms);
        plane.register(asked, plane.now_ms()).unwrap();
    }
    plane.let_pass(9_000);
    plane.reconcile(false, plane.now_ms()).unwrap();
    let ended = dir.stored().nodes["c"].expires_unix_ms;
    drop(plane);

    let before = time_of_day_ms();
    let plane = opened(&dir);
    let after = plane.now_ms();
    let nodes = dir.stored().nodes;
    for (node_id, lease_ms) in [("a", 10_000), ("b", 60_000)] {
        let ends = nodes[node_id].expires_unix_ms;
        let expected = before + lease_ms..=after + lease_ms;
        assert!(expected.contains(&ends), "{node_id}: {ends}, {expected:?}");
    }
    assert_eq!(nodes["c"].state, StoredNodeState::Expired);
    assert!(nodes["c"].expires_unix_ms <= ended);
}

/// A state from before the plane granted writes names neither a length of a lease nor a
/// grant. The node keeps its token, is not taken as lost before the longest lease that it
/// can have has ended, and gets its grants with the next renewal.
#[test]
fn a_node_from_before_the_grants_goes_on_with_its_lease() {
    let dir = Directory::new("before-grants");
    let plane = opened(&dir);
    report_copy(&plane, "a", ShardReplicaRole::Primary, plane.now_ms());
    let held = plane.register(registration("a"), plane.now_ms()).unwrap();
    assert_eq!(held.write_grants.len(), 1);
    drop(plane);
    let written = std::fs::read(dir.state()).unwrap();
    let mut state: serde_json::Value = serde_json::from_slice(&written).unwrap();
    let node = state["nodes"]["a"].as_object_mut().unwrap();
    for field in ["lease_ms", "grants"] {
        node.remove(field).unwrap();
    }
    std::fs::write(dir.state(), serde_json::to_vec_pretty(&state).unwrap()).unwrap();

    let plane = opened(&dir);
    let ends = dir.stored().nodes["a"].expires_unix_ms;
    let (still_held, _) = plane.reconcile(false, ends - 1).unwrap();
    assert_eq!(still_held.actions, vec![]);
    assert_eq!(dir.stored().nodes["a"].state, StoredNodeState::Active);
    assert!(ends >= held.expires_unix_ms - held.lease_ms + 300_000);
    let renewal = RenewNodeLeaseRequest {
        node_id: "a".into(),
        lease_token: held.lease_token,
        lease_ms: 10_000,
        ..Default::default()
    };
    let renewed = plane.renew(renewal, plane.now_ms()).unwrap();
    let granted: Vec<_> = renewed.write_grants.iter().map(|it| &it.shard_id).collect();
    assert_eq!(granted, ["s0"]);
    plane.reconcile(false, ends).unwrap();
    assert_eq!(dir.stored().nodes["a"].state, StoredNodeState::Expired);
}
