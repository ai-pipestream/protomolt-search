//! A primary restored from a backup: its log names none of the copies' logs. The node
//! of a copy turns the image down and keeps its rows, so the plan gives the copy that
//! the shard lacks to a free node, and names the kept copy with the command that frees
//! its node.

use crate::control_plane::state::{StoredLogPosition, StoredRole};
use crate::pb::{LogPosition, PlacementActionKind};

use super::*;

fn report(plane: &DurableControlPlane, lease: &NodeLease, role: ShardReplicaRole, log: &str) {
    let mut replica = replica_state("s0", role, 10, 1, 0..=u64::MAX);
    replica.ready = role == ShardReplicaRole::Primary;
    replica.keeps_its_rows = role == ShardReplicaRole::Replica;
    replica.log_position = Some(LogPosition {
        wal_generation: 1,
        clock: 10,
        log_id: log.into(),
        // The log of a restored primary went on from the one of its backup.
        earlier: (role == ShardReplicaRole::Primary)
            .then(|| crate::pb::LogEnd {
                log_id: "log-of-the-backup".into(),
                end_clock: 7,
            })
            .into_iter()
            .collect(),
        ..Default::default()
    });
    let request = ReportShardRequest {
        collection: String::new(),
        node_id: lease.node_id.clone(),
        lease_token: lease.lease_token,
        replica: Some(replica),
        number: next_number(),
    };
    plane.report(request, 100).unwrap();
}

#[test]
fn the_copy_goes_to_a_free_node_and_the_kept_one_is_named() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        ..Default::default()
    });
    let join = |id: &str| register(&plane, id, &format!("http://{id}"), id, 100);
    let (a, c) = (join("a"), join("c"));
    report(&plane, &a, ShardReplicaRole::Primary, "log-restored");
    report(&plane, &c, ShardReplicaRole::Replica, "log-before");
    let (plan, _) = plane.reconcile(false, 100).unwrap();
    let copies = |plan: &crate::pb::ClusterPlan| -> Vec<String> {
        let copies = plan.actions.iter();
        let copies = copies.filter(|it| it.kind == PlacementActionKind::CopyReplica as i32);
        copies.map(|it| it.target_node_id.clone()).collect()
    };
    assert!(copies(&plan).is_empty(), "{:?}", plan.actions);
    let said: Vec<&String> = plan.refused_actions.iter().map(|it| &it.reason).collect();
    assert!(
        said.iter().any(|it| it.contains("give-up-copy")),
        "{said:?}"
    );
    join("d");
    let (plan, _) = plane.reconcile(false, 200).unwrap();
    assert_eq!(copies(&plan), ["d"], "{:?}", plan.actions);
    let said: Vec<&String> = plan.refused_actions.iter().map(|it| &it.reason).collect();
    let named = said.iter().any(|it| {
        it.contains("node \"d\"") && it.contains("node \"c\"") && it.contains("give-up-copy")
    });
    assert!(named, "{said:?}");
}

/// The primary's node is emptied: the copy goes to the free node, not to the one that
/// keeps its rows, and the refusal names that one.
#[test]
fn the_node_of_a_restored_primary_can_be_emptied() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        ..Default::default()
    });
    let join = |id: &str| register(&plane, id, &format!("http://{id}"), id, 100);
    let (a, c, _d) = (join("a"), join("c"), join("d"));
    report(&plane, &a, ShardReplicaRole::Primary, "log-restored");
    report(&plane, &c, ShardReplicaRole::Replica, "log-before");
    let request = crate::pb::DrainNodeRequest {
        collection: String::new(),
        node_id: a.node_id.clone(),
        lease_token: a.lease_token,
    };
    plane.drain(request, 100).unwrap();
    let (plan, _) = plane.reconcile(false, 200).unwrap();
    let copies: Vec<(&str, &str)> = plan
        .actions
        .iter()
        .filter(|it| it.kind == PlacementActionKind::CopyReplica as i32)
        .map(|it| (it.target_node_id.as_str(), it.reason.as_str()))
        .collect();
    assert_eq!(copies, [("d", "graceful drain")], "{:?}", plan.actions);
    let said: Vec<&String> = plan.refused_actions.iter().map(|it| &it.reason).collect();
    assert!(
        said.iter()
            .any(|it| it.contains("node \"c\"") && it.contains("give-up-copy")),
        "{said:?}"
    );
}

/// A copy that is only not ready, as one still catching up, is not one that keeps its
/// rows: the plane counts it as under way and plans no copy elsewhere, nor a refusal.
#[test]
fn a_copy_that_is_not_ready_without_keeping_its_rows_is_not_named() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        ..Default::default()
    });
    let join = |id: &str| register(&plane, id, &format!("http://{id}"), id, 100);
    let (a, c, _d) = (join("a"), join("c"), join("d"));
    report(&plane, &a, ShardReplicaRole::Primary, "log-a");
    let mut replica = replica_state("s0", ShardReplicaRole::Replica, 10, 1, 0..=u64::MAX);
    replica.ready = false;
    replica.log_position = Some(LogPosition {
        wal_generation: 1,
        clock: 4,
        log_id: "log-a".into(),
        ..Default::default()
    });
    let request = ReportShardRequest {
        collection: String::new(),
        node_id: c.node_id.clone(),
        lease_token: c.lease_token,
        replica: Some(replica),
        number: next_number(),
    };
    plane.report(request, 100).unwrap();
    let (plan, _) = plane.reconcile(false, 200).unwrap();
    let elsewhere = plan
        .actions
        .iter()
        .any(|it| it.kind == PlacementActionKind::CopyReplica as i32 && it.target_node_id == "d");
    assert!(!elsewhere, "{:?}", plan.actions);
    let said: Vec<&String> = plan.refused_actions.iter().map(|it| &it.reason).collect();
    assert!(
        !said.iter().any(|it| it.contains("give-up-copy")),
        "{said:?}"
    );
}

/// Once another node has the copy that the shard needs, the kept one is still named, with
/// the command that frees its node: the operator of the plane sees it, not only the log
/// of its node.
#[test]
fn the_kept_copy_stays_named_once_the_shard_has_its_copies() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        ..Default::default()
    });
    let join = |id: &str| register(&plane, id, &format!("http://{id}"), id, 100);
    let (a, c, d) = (join("a"), join("c"), join("d"));
    report(&plane, &a, ShardReplicaRole::Primary, "log-restored");
    report(&plane, &c, ShardReplicaRole::Replica, "log-before");
    let mut copy = replica_state("s0", ShardReplicaRole::Replica, 10, 1, 0..=u64::MAX);
    copy.log_position = Some(LogPosition {
        wal_generation: 1,
        clock: 10,
        log_id: "log-restored".into(),
        ..Default::default()
    });
    let request = ReportShardRequest {
        collection: String::new(),
        node_id: d.node_id.clone(),
        lease_token: d.lease_token,
        replica: Some(copy),
        number: next_number(),
    };
    plane.report(request, 100).unwrap();
    let (plan, _) = plane.reconcile(false, 200).unwrap();
    let copies = plan.actions.iter();
    let copies: Vec<_> = copies
        .filter(|it| it.kind == PlacementActionKind::CopyReplica as i32)
        .collect();
    assert!(copies.is_empty(), "{copies:?}");
    let said: Vec<&String> = plan.refused_actions.iter().map(|it| &it.reason).collect();
    let named = said
        .iter()
        .any(|it| it.contains("node \"c\"") && it.contains("give-up-copy"));
    assert!(named, "{said:?}");
}

/// The right backup goes into the primary after a wrong one: its log names the copy's
/// again, so the copy lacks nothing and has nothing of its own. The plan sends it an
/// image although its node still reports that it keeps its rows, and names it no more.
#[test]
fn a_kept_copy_gets_its_image_once_the_primary_has_its_log_again() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        ..Default::default()
    });
    let join = |id: &str| register(&plane, id, &format!("http://{id}"), id, 100);
    let (a, c) = (join("a"), join("c"));
    report(&plane, &a, ShardReplicaRole::Primary, "log-restored");
    report(&plane, &c, ShardReplicaRole::Replica, "log-before");
    let (plan, _) = plane.reconcile(false, 100).unwrap();
    assert!(plan.actions.is_empty(), "{:?}", plan.actions);
    report(&plane, &a, ShardReplicaRole::Primary, "log-before");
    report(&plane, &c, ShardReplicaRole::Replica, "log-before");
    let (plan, _) = plane.reconcile(false, 200).unwrap();
    let to_c = plan
        .actions
        .iter()
        .any(|it| it.kind() == PlacementActionKind::CopyReplica && it.target_node_id == "c");
    assert!(to_c, "{:?}", plan.actions);
    let said: Vec<&String> = plan.refused_actions.iter().map(|it| &it.reason).collect();
    assert!(
        !said.iter().any(|it| it.contains("give-up-copy")),
        "{said:?}"
    );
}

/// `c` keeps its rows from `a`, in the log that `a` reports or in another one. `a` is
/// then lost, unless it is to live.
fn with_a_kept_copy(log: &str, is_lost: bool) -> (DurableControlPlane, crate::pb::ClusterPlan) {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        lease_ms: 10_000,
        ..Default::default()
    });
    let (a, c) = (
        register(&plane, "a", "http://a", "a", 0),
        register(&plane, "c", "http://c", "c", 0),
    );
    report(&plane, &a, ShardReplicaRole::Primary, "log-restored");
    report(&plane, &c, ShardReplicaRole::Replica, log);
    super::promotion::renew(&plane, &c, 9_000);
    let now = if is_lost { 12_000 } else { 9_000 };
    let (plan, _) = plane.reconcile(false, now).unwrap();
    (plane, plan)
}

fn force_c(plane: &DurableControlPlane, accept_record_loss: bool) -> Result<(), tonic::Status> {
    let request = crate::pb::ForcePromoteReplicaRequest {
        shard_id: "s0".into(),
        node_id: "c".into(),
        accept_record_loss,
        ..Default::default()
    };
    plane.force_promote(request, 12_000)
}

/// The primary is lost for good, and the only copy left keeps its rows. It does not take
/// over by itself; the plan names it with what is known of its records, and an operator
/// can have it lead. The plan then says how many records were given up, if that is known.
#[test]
fn a_kept_copy_takes_over_by_force() {
    for (log, given_up, says) in [
        ("log-before", None, "not comparable"),
        (
            "log-of-the-backup",
            Some(3),
            "stands at record 10 of log \"log-of-the-backup\", 3 past record 7, where the \
             primary's log went on from it, and lacks what the primary wrote in the 3 records \
             after that, up to its last report",
        ),
        (
            "log-restored",
            Some(0),
            "node \"c\" is at clock 10, as far as",
        ),
    ] {
        let (plane, plan) = with_a_kept_copy(log, true);
        let primary = |plan: &crate::pb::ClusterPlan| {
            let mut copies = plan.replicas.iter();
            let leads = copies.find(|it| it.role() == ShardReplicaRole::Primary);
            leads.unwrap().node_id.clone()
        };
        assert_eq!(primary(&plan), "a");
        let said: Vec<&String> = (plan.refused_actions.iter())
            .filter(|it| it.kind == PlacementActionKind::PromoteReplica as i32)
            .map(|it| &it.reason)
            .collect();
        assert_eq!(said.len(), 1, "{said:?}");
        for part in ["keeps rows of its own", "ForcePromoteReplica", says] {
            assert!(said[0].contains(part), "{part:?} in {said:?}");
        }
        let asked = force_c(&plane, false).unwrap_err();
        assert_eq!(asked.code(), tonic::Code::InvalidArgument);
        assert!(asked.message().contains(says), "{asked:?}");
        force_c(&plane, true).unwrap();
        let plan = plane.plan().unwrap();
        assert_eq!(primary(&plan), "c");
        assert_eq!(plan.forced_promotions[0].records_given_up, given_up);
        let c = plan.replicas.iter().find(|it| it.node_id == "c");
        assert!(c.unwrap().ready, "no route leads to it");
    }
}

/// `b` is ready and has more of the log than `c`, which an operator has lead all the same.
/// It leads in the plan that the call makes, and after a report that its node sent before
/// it heard of it. The record names the one that leads.
#[test]
fn a_forced_copy_leads_although_a_ready_one_has_more() {
    let (plane, _) = with_a_kept_copy("log-before", false);
    let b = register(&plane, "b", "http://b", "b", 9_000);
    let mut ready = replica_state("s0", ShardReplicaRole::Replica, 10, 1, 0..=u64::MAX);
    ready.log_position = Some(LogPosition {
        wal_generation: 1,
        clock: 12,
        log_id: "log-before".into(),
        ..Default::default()
    });
    let request = ReportShardRequest {
        node_id: b.node_id.clone(),
        lease_token: b.lease_token,
        replica: Some(ready),
        number: next_number(),
        ..Default::default()
    };
    plane.report(request, 9_000).unwrap();
    plane.reconcile(false, 12_000).unwrap();
    force_c(&plane, true).unwrap();
    let leads = |now| {
        let (plan, _) = plane.reconcile(false, now).unwrap();
        let mut copies = plan.replicas.iter();
        let leads = copies.find(|it| it.role() == ShardReplicaRole::Primary);
        assert_eq!(plan.forced_promotions.last().unwrap().node_id, "c");
        leads.unwrap().node_id.clone()
    };
    assert_eq!(leads(12_000), "c");
    let lease = NodeLease {
        node_id: "c".into(),
        lease_token: plane.lock_state().unwrap().nodes["c"].lease_token,
        ..Default::default()
    };
    report(&plane, &lease, ShardReplicaRole::Replica, "log-before");
    assert_eq!(leads(12_000), "c");
}

/// A primary that is there and not ready has no route of its own, and no other copy can
/// take over: the plan says so.
#[test]
fn the_plan_names_a_primary_that_is_not_ready() {
    let (plane, _) = with_a_kept_copy("log-before", false);
    let forget = |copy: &mut crate::control_plane::state::StoredReplica| {
        copy.keeps_its_rows = false;
    };
    (plane.lock_state().unwrap().replicas.values_mut()).for_each(forget);
    // A closed or removed one is not there to become ready, nor is one on a lost node.
    for (is_ready, closed, removed, now, names_it) in [
        (true, "", false, 9_000, false),
        (false, "", false, 9_000, true),
        (false, "shut", false, 9_000, false),
        (false, "", true, 9_000, false),
        (false, "", false, 12_000, false),
    ] {
        {
            let mut state = plane.lock_state().unwrap();
            let a = state.replicas.values_mut().find(|it| it.node_id == "a");
            let a = a.unwrap();
            (a.ready, a.closed, a.removed) = (is_ready, closed.into(), removed);
        }
        let (plan, _) = plane.reconcile(false, now).unwrap();
        let mut said = plan.refused_actions.iter().map(|it| &it.reason);
        let is_named = said.any(|it| it.contains("on node \"a\" is not ready"));
        assert_eq!(is_named, names_it, "{:?}", plan.refused_actions);
    }
}

/// A kept copy that its node does not serve is not offered either, and the primary itself
/// is none to force.
#[test]
fn a_closed_copy_and_the_primary_are_not_forced() {
    let (plane, _) = with_a_kept_copy("log-before", true);
    for (closed, removed, role, why) in [
        ("shut", false, StoredRole::Replica, "does not serve"),
        ("", true, StoredRole::Replica, "does not serve"),
        ("", false, StoredRole::Primary, "it is the primary"),
    ] {
        {
            let mut state = plane.lock_state().unwrap();
            let c = state.replicas.values_mut().find(|it| it.node_id == "c");
            let c = c.unwrap();
            (c.closed, c.removed, c.role) = (closed.into(), removed, role);
        }
        let refused = force_c(&plane, true).unwrap_err();
        assert!(refused.message().contains(why), "{refused:?}");
        if role == StoredRole::Replica {
            let (plan, _) = plane.reconcile(false, 12_000).unwrap();
            let mut said = plan.refused_actions.iter().map(|it| &it.reason);
            assert!(!said.any(|it| it.contains("ForcePromoteReplica")));
        }
    }
}

/// A copy that is not ready and keeps no rows can be a half one: the plan does not offer
/// it, and the refusal says why it is none for an operator.
#[test]
fn a_copy_that_may_be_a_half_one_is_not_forced() {
    let (plane, _) = with_a_kept_copy("log-before", true);
    let forget = |copy: &mut crate::control_plane::state::StoredReplica| {
        copy.keeps_its_rows &= copy.node_id != "c";
    };
    (plane.lock_state().unwrap().replicas.values_mut()).for_each(forget);
    let (plan, _) = plane.reconcile(false, 12_000).unwrap();
    let mut said = plan.refused_actions.iter().map(|it| &it.reason);
    assert!(!said.any(|it| it.contains("ForcePromoteReplica")));
    let refused = force_c(&plane, true).unwrap_err();
    assert!(
        refused.message().contains("can lack any part"),
        "{refused:?}"
    );
}

/// While the primary lives no copy is forced, and the plan does not offer it.
#[test]
fn a_kept_copy_is_not_forced_beside_a_living_primary() {
    let (plane, plan) = with_a_kept_copy("log-before", false);
    let mut refused = plan.refused_actions.iter();
    let promotes =
        |it: &&crate::pb::RefusedPlacementAction| it.reason.contains("ForcePromoteReplica");
    assert!(refused.find(promotes).is_none(), "{plan:?}");
    let refused = force_c(&plane, true).unwrap_err();
    assert!(
        refused.message().contains("serving primary on node \"a\""),
        "{refused:?}"
    );
}

/// Where the log of a primary went on from that of a copy, which is a number only while the
/// two logs have one clock and the copy stands past that end.
#[test]
fn the_end_from_which_a_restored_log_went_on() {
    let end = |log_id: &str| crate::pb::LogEnd {
        log_id: log_id.into(),
        end_clock: 7,
    };
    let primary = LogPosition {
        wal_generation: 1,
        clock: 12,
        log_id: "restored".into(),
        earlier: vec![end("before")],
        took_in: vec![end("taken in")],
        ..Default::default()
    };
    for (log, generation, clock, parted) in [
        ("before", 1, 9, Some(7)),
        ("before", 1, 7, None),
        ("before", 2, 9, None),
        ("taken in", 1, 9, None),
        ("restored", 1, 9, None),
    ] {
        let copy = LogPosition {
            wal_generation: generation,
            clock,
            log_id: log.into(),
            ..Default::default()
        };
        let [primary, copy] = [&primary, &copy].map(|it| StoredLogPosition::from(it.clone()));
        assert_eq!(
            primary.parted_from(&copy),
            parted,
            "{log} {generation} {clock}"
        );
    }
}
