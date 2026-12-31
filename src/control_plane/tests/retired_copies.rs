//! Copies that another one has replaced, because their node was away or is to
//! be emptied: when the plan lists their removal, and what it says when it
//! can't.

use super::needed_copies::{moved_away, queue_removal, removals_at};
use super::replaced::planning;
use super::*;
use crate::control_plane::state::{replica_key, StoredReplica};

/// `node` is to be emptied: it gets no new copies, and its own are copied and
/// then removed.
fn drain(plane: &DurableControlPlane, node: &NodeLease, now: u64) {
    let request = DrainNodeRequest {
        collection: String::new(),
        node_id: node.node_id.clone(),
        lease_token: node.lease_token,
    };
    plane.drain(request, now).unwrap();
}

/// `node` makes the copy of `s0` that the plan has for it.
fn copy_to(plane: &DurableControlPlane, node: &NodeLease, now: u64) {
    let (plan, _) = plane.reconcile(false, now).unwrap();
    let kind = PlacementActionKind::CopyReplica as i32;
    let mut copies = plan.actions.iter().filter(|one| one.kind == kind);
    let copy = copies.find(|one| one.target_node_id == node.node_id);
    let copy = copy.expect("a copy for the node");
    if copy.hands_over {
        stops_writes(plane, &copy.source_node_id, copy.action_id);
    }
    let copied = replica_state("s0", ShardReplicaRole::Replica, 10, 1, 0..=u64::MAX);
    complete(plane, node, copy.action_id, vec![copied], now).unwrap();
}

/// A node that is being emptied would keep its copy for good if a short
/// absence of the other node took the removal back for good.
#[test]
fn a_removal_waits_for_a_replacement_that_comes_back() {
    let (plane, [_, b]) = planning(ControlPolicy {
        replication_factor: 1,
        ..Default::default()
    });
    // The lease of `a` lasts longer.
    let a = register(&plane, "a", "http://a", "a", 200);
    report(&plane, &a, "s0", ShardReplicaRole::Primary, 10, 1, 200);
    drain(&plane, &a, 200);
    copy_to(&plane, &b, 200);
    let away = b.expires_unix_ms;
    assert_eq!(
        removals_at(&plane, away - 1),
        (vec!["a".into()], "b".into())
    );
    assert_eq!(removals_at(&plane, away), (vec![], "b".into()));
    let b = register(&plane, "b", "http://b", "b", away + 1);
    // It can have come back with another disk.
    assert_eq!(removals_at(&plane, away + 1), (vec![], "b".into()));
    let copy = replica_state("s0", ShardReplicaRole::Primary, 10, 1, 0..=u64::MAX);
    report_replica(&plane, &b, copy, away + 1);
    assert_eq!(
        removals_at(&plane, away + 1),
        (vec!["a".into()], "b".into())
    );
}

/// `c` becomes the primary when the lease of `b` ends. If it was to remove its
/// copy, that can be gone by then, so the one on `a`, which is to go as well,
/// stays until `c` says that it has its own.
#[test]
fn a_primary_that_may_be_removed_already_does_not_stand_in_for_another_copy() {
    for was_to_go in [false, true] {
        let (plane, [_, b]) = moved_away();
        let lost = b.expires_unix_ms;
        let [a, c] =
            ["a", "c"].map(|id| register(&plane, id, &format!("http://{id}"), id, lost - 1));
        // `c` has read a row that `b` had not told the plane of yet.
        let copy = |role, rows| replica_state("s0", role, rows, 1, 0..=u64::MAX);
        for (node, rows) in [(&a, 10), (&c, 11)] {
            report_replica(
                &plane,
                node,
                copy(ShardReplicaRole::Replica, rows),
                lost - 1,
            );
        }
        let (of_a, mut before) = (vec!["a".to_string()], vec!["a".to_string()]);
        if was_to_go {
            queue_removal(&plane, &c, "s0");
            before.push("c".into());
        }
        assert_eq!(removals_at(&plane, lost - 1), (before, "b".into()));
        let after = if was_to_go { vec![] } else { of_a.clone() };
        assert_eq!(removals_at(&plane, lost), (after, "c".into()));
        report_replica(&plane, &c, copy(ShardReplicaRole::Primary, 11), lost);
        assert_eq!(removals_at(&plane, lost), (of_a, "c".into()));
    }
}

/// The other node is there, but its copy is broken. The first node is away, so
/// its copy can't take over.
#[test]
fn a_removal_waits_for_a_replacement_that_is_not_ready() {
    let (plane, [a, b]) = moved_away();
    let now = a.expires_unix_ms;
    let mut copy = replica_state("s0", ShardReplicaRole::Primary, 10, 1, 0..=u64::MAX);
    copy.ready = false;
    report_replica(&plane, &b, copy.clone(), now);
    assert_eq!(removals_at(&plane, now), (vec![], "b".into()));
    copy.ready = true;
    report_replica(&plane, &b, copy, now);
    assert_eq!(removals_at(&plane, now), (vec!["a".into()], "b".into()));
}

/// A copy of another shard has other rows.
#[test]
fn a_copy_of_another_shard_does_not_count() {
    let (plane, [_, b]) = moved_away();
    let lost = b.expires_unix_ms;
    register(&plane, "c", "http://c", "c", lost - 1);
    let mut state = plane.lock_state().unwrap();
    let other = StoredReplica {
        shard_id: "s1".into(),
        node_id: "c".into(),
        ..state.replicas[&replica_key("s0", "b")].clone()
    };
    state.replicas.insert(replica_key("s1", "c"), other);
    drop(state);
    let (plan, _) = plane.reconcile(false, lost).unwrap();
    let is_removal = |one: &&crate::pb::PlacementAction| one.reason.contains("promoted");
    assert_eq!(plan.actions.iter().find(is_removal), None);
}

/// The replacement comes back after all, when the first copy has already taken
/// its place.
#[test]
fn a_copy_that_is_the_primary_again_is_not_removed() {
    let (plane, [_, b]) = moved_away();
    let lost = b.expires_unix_ms;
    let a = register(&plane, "a", "http://a", "a", lost);
    report(&plane, &a, "s0", ShardReplicaRole::Replica, 10, 1, lost);
    assert_eq!(removals_at(&plane, lost), (vec![], "a".into()));
    register(&plane, "b", "http://b", "b", lost + 1);
    assert_eq!(removals_at(&plane, lost + 1), (vec![], "a".into()));
}

/// The lease of the other node ends while a node removes its copy, so the
/// plane makes that copy the primary. The node says that it is gone, and the
/// other one takes over once it is back.
#[test]
fn a_copy_that_became_the_primary_while_it_was_removed_gives_way() {
    let (plane, [_, b]) = moved_away();
    let lost = b.expires_unix_ms;
    let a = register(&plane, "a", "http://a", "a", lost - 1);
    report(&plane, &a, "s0", ShardReplicaRole::Replica, 10, 1, lost - 1);
    let listed = (vec!["a".into()], "b".into());
    assert_eq!(removals_at(&plane, lost - 1), listed);
    assert_eq!(removals_at(&plane, lost), (vec![], "a".into()));
    let b = register(&plane, "b", "http://b", "b", lost + 1);
    assert_eq!(removals_at(&plane, lost + 1), (vec![], "a".into()));
    let mut gone = replica_state("s0", ShardReplicaRole::Primary, 10, 1, 0..=u64::MAX);
    gone.ready = false;
    report_replica(&plane, &a, gone, lost + 1);
    assert_eq!(removals_at(&plane, lost + 1), (vec![], "a".into()));
    report(&plane, &b, "s0", ShardReplicaRole::Replica, 10, 1, lost + 1);
    assert_eq!(removals_at(&plane, lost + 1), (vec![], "b".into()));
}

/// Two nodes are emptied one after the other. The copy on the second one counts
/// until it is to go too. The third node is lost before either has removed its
/// copy: both are ready, but neither may go because of the other.
#[test]
fn copies_that_are_to_go_do_not_stand_in_for_each_other() {
    let (plane, [_, b]) = planning(ControlPolicy {
        replication_factor: 1,
        ..Default::default()
    });
    let c = register(&plane, "c", "http://c", "c", 100);
    let [a, b] = ["a", &b.node_id].map(|id| register(&plane, id, &format!("http://{id}"), id, 200));
    report(&plane, &a, "s0", ShardReplicaRole::Primary, 10, 1, 200);
    // The first copy goes to `b`: its name comes before `c`.
    drain(&plane, &a, 200);
    copy_to(&plane, &b, 200);
    drain(&plane, &b, 200);
    assert_eq!(removals_at(&plane, 200), (vec!["a".into()], "b".into()));
    copy_to(&plane, &c, 200);
    let lost = c.expires_unix_ms;
    let both = vec!["a".into(), "b".into()];
    assert_eq!(removals_at(&plane, lost - 1), (both, "c".into()));
    assert_eq!(removals_at(&plane, lost), (vec![], "c".into()));
}

/// A copy that was to go, and that its node has made anew since, is as good as
/// any other.
#[test]
fn a_copy_that_was_made_again_is_not_removed() {
    let (plane, [a, b]) = moved_away();
    let now = a.expires_unix_ms;
    let a = register(&plane, "a", "http://a", "a", now);
    let mut broken = replica_state("s0", ShardReplicaRole::Replica, 10, 1, 0..=u64::MAX);
    broken.ready = false;
    report_replica(&plane, &a, broken, now);
    drain(&plane, &b, now);
    assert_eq!(removals_at(&plane, now), (vec!["a".into()], "b".into()));
    copy_to(&plane, &a, now);
    assert_eq!(removals_at(&plane, now), (vec!["b".into()], "a".into()));
}

/// What the plan could not do at `now`, and why.
fn refusals_at(plane: &DurableControlPlane, now: u64) -> Vec<(i32, String)> {
    let (plan, _) = plane.reconcile(false, now).unwrap();
    let of_shard = |one: &crate::pb::RefusedPlacementAction| one.shard_id == "s0";
    let refused = plan.refused_actions.into_iter().filter(of_shard);
    refused.map(|one| (one.kind, one.reason)).collect()
}

/// A node that is to be emptied keeps the only copy when no other node is there
/// to take one, and the plan says so. It goes on when one joins.
#[test]
fn a_node_with_the_only_copy_is_not_emptied_without_another_node() {
    let (plane, _) = planning(ControlPolicy {
        replication_factor: 1,
        ..Default::default()
    });
    let now = 100_000;
    let a = register(&plane, "a", "http://a", "a", now);
    report(&plane, &a, "s0", ShardReplicaRole::Primary, 10, 1, now);
    assert_eq!(refusals_at(&plane, now), vec![]);
    drain(&plane, &a, now);
    let copy = PlacementActionKind::CopyReplica as i32;
    let reason = "node \"a\" cannot be emptied: it serves shard \"s0\", and no other active \
                  node is there to take a copy";
    assert_eq!(refusals_at(&plane, now), vec![(copy, reason.to_string())]);
    assert_eq!(removals_at(&plane, now), (vec![], "a".into()));
    let b = register(&plane, "b", "http://b", "b", now);
    assert_eq!(refusals_at(&plane, now), vec![]);
    copy_to(&plane, &b, now);
    assert_eq!(removals_at(&plane, now), (vec!["a".into()], "b".into()));
}

/// The plan says which removal waits, and for what.
#[test]
fn the_plan_says_that_a_removal_waits() {
    let (plane, [_, b]) = moved_away();
    let lost = b.expires_unix_ms;
    assert_eq!(refusals_at(&plane, lost - 1), vec![]);
    let removal = PlacementActionKind::DropReplica as i32;
    let reason = "node \"a\" keeps its copy of shard \"s0\" for now: no node that is there \
                  has reported another ready copy that stays";
    assert_eq!(refusals_at(&plane, lost), vec![(removal, reason.into())]);
}

/// The copies of `s0` as the plane has them: the node, its role, and whether
/// it is ready.
fn copies_at(plane: &DurableControlPlane, now: u64) -> Vec<(String, ShardReplicaRole, bool)> {
    let (plan, _) = plane.reconcile(false, now).unwrap();
    let copies = plan.replicas.iter().filter(|one| one.shard_id == "s0");
    let shown = copies.map(|one| (one.node_id.clone(), one.role(), one.ready));
    shown.collect()
}

/// A node takes its role from a plan, and another copy can have become the
/// primary before the report is in. The report does not take that back: a
/// second primary would be the one that writes go to, or that copies follow.
#[test]
fn a_report_with_an_old_role_makes_no_second_primary() {
    use ShardReplicaRole::{Primary, Replica};
    for ready in [true, false] {
        let (plane, [a, b]) = planning(ControlPolicy {
            replication_factor: 2,
            ..Default::default()
        });
        report(&plane, &a, "s0", Primary, 10, 1, 5);
        copy_to(&plane, &b, 5);
        let first = vec![("a".into(), Primary, true), ("b".into(), Replica, true)];
        assert_eq!(copies_at(&plane, 5), first);

        let late = a.expires_unix_ms;
        let b = register(&plane, "b", "http://b", "b", late - 1);
        report(&plane, &b, "s0", Replica, 10, 1, late - 1);
        let promoted = vec![("a".into(), Replica, true), ("b".into(), Primary, true)];
        assert_eq!(copies_at(&plane, late), promoted);

        let a = register(&plane, "a", "http://a", "a", late);
        let mut old = replica_state("s0", Primary, 10, 1, 0..=u64::MAX);
        old.ready = ready;
        report_replica(&plane, &a, old, late);
        let kept = vec![("a".into(), Replica, ready), ("b".into(), Primary, true)];
        assert_eq!(copies_at(&plane, late), kept);
    }
}
