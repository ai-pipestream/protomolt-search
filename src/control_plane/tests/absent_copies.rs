//! A copy on an expired node that reported further than every candidate holds
//! the takeover back until its node comes back, unless an operator forces one.

use crate::pb::ClusterPlan;

use super::*;

/// Every lease here ends at 10_000; a node that renews at 5_000 keeps its own.
const AFTER_THE_LEASES: u64 = 10_101;

fn plane() -> DurableControlPlane {
    DurableControlPlane::in_memory(ControlPolicy {
        lease_ms: 10_000,
        replication_factor: 3,
        ..Default::default()
    })
}

/// s0 as `role` at clock `clock` of WAL generation 1 of `log`, with as many rows.
fn copy(role: ShardReplicaRole, clock: u64, log: &str) -> ShardReplicaState {
    let mut copy = replica_state("s0", role, clock, 1, 0..=u64::MAX);
    if let Some(position) = copy.log_position.as_mut() {
        position.log_id = log.into();
    }
    copy
}

fn renew(plane: &DurableControlPlane, lease: &NodeLease, now: u64) {
    super::promotion::renew(plane, lease, now);
}

/// a leads at clock 15 of log-a, c reports `c`, d reports `d`. Only c renews,
/// so a and d are lost together.
fn lost_with(c: ShardReplicaState, d: ShardReplicaState) -> (DurableControlPlane, ClusterPlan) {
    let plane = plane();
    let [a, nc, nd] =
        ["a", "c", "d"].map(|id| register(&plane, id, &format!("http://{id}"), id, 0));
    report_replica(&plane, &a, copy(ShardReplicaRole::Primary, 15, "log-a"), 0);
    report_replica(&plane, &nc, c, 0);
    report_replica(&plane, &nd, d, 0);
    plane.reconcile(false, 0).unwrap();
    renew(&plane, &nc, 5_000);
    let (plan, _) = plane.reconcile(false, AFTER_THE_LEASES).unwrap();
    (plane, plan)
}

fn primary_of(plan: &ClusterPlan) -> &str {
    let mut copies = plan.replicas.iter().filter(|copy| copy.shard_id == "s0");
    let primary = copies.find(|copy| copy.role() == ShardReplicaRole::Primary);
    &primary.unwrap().node_id
}

fn promote_refusal(plan: &ClusterPlan) -> Option<&str> {
    let mut refused = plan.refused_actions.iter();
    let refusal = refused.find(|it| it.kind == PlacementActionKind::PromoteReplica as i32);
    refusal.map(|it| it.reason.as_str())
}

/// d reported five records past the primary's last report and past c, then
/// its node expired with a's: the plane promotes no one, and says why. Once d
/// is back and reports, it takes over without an operator.
#[test]
fn a_lost_copy_with_more_holds_the_takeover_back_until_it_is_back() {
    let replica = ShardReplicaRole::Replica;
    let (plane, plan) = lost_with(copy(replica, 15, "log-a"), copy(replica, 20, "log-a"));
    assert_eq!(primary_of(&plan), "a");
    let reason = promote_refusal(&plan).expect("a refused promotion");
    for part in [
        "the copy on node \"c\" has every record",
        "the copy on node \"d\", expired at unix ms 10000",
        "reported 5 records and 5 rows past it (20 rows against 15)",
        "ForcePromoteReplica",
    ] {
        assert!(reason.contains(part), "{part:?} in {reason}");
    }
    let d = register(&plane, "d", "http://d", "d", 11_000);
    report_replica(&plane, &d, copy(replica, 20, "log-a"), 11_000);
    let (plan, _) = plane.reconcile(false, 11_000).unwrap();
    assert_eq!(primary_of(&plan), "d");
    assert_eq!(promote_refusal(&plan), None);
}

/// Only the primary is lost and the copies are level: one takes over at once.
#[test]
fn level_copies_take_over_as_soon_as_the_primary_is_lost() {
    let plane = plane();
    let [a, nc, nd] =
        ["a", "c", "d"].map(|id| register(&plane, id, &format!("http://{id}"), id, 0));
    report_replica(&plane, &a, copy(ShardReplicaRole::Primary, 15, "log-a"), 0);
    report_replica(&plane, &nc, copy(ShardReplicaRole::Replica, 15, "log-a"), 0);
    report_replica(&plane, &nd, copy(ShardReplicaRole::Replica, 15, "log-a"), 0);
    plane.reconcile(false, 0).unwrap();
    renew(&plane, &nc, 5_000);
    renew(&plane, &nd, 5_000);
    let (plan, _) = plane.reconcile(false, AFTER_THE_LEASES).unwrap();
    assert_ne!(primary_of(&plan), "a");
    assert_eq!(promote_refusal(&plan), None);
}

/// A lost copy that has only as much as c holds nothing back.
#[test]
fn a_lost_copy_with_no_more_holds_nothing_back() {
    let replica = ShardReplicaRole::Replica;
    let (_, plan) = lost_with(copy(replica, 15, "log-a"), copy(replica, 15, "log-a"));
    assert_eq!(primary_of(&plan), "c");
    assert_eq!(promote_refusal(&plan), None);
}

/// A lost copy that its node removed, or gave up, holds nothing back.
#[test]
fn a_removed_or_given_up_copy_holds_nothing_back() {
    let replica = ShardReplicaRole::Replica;
    for given_up in [false, true] {
        let gone = ShardReplicaState {
            ready: false,
            removed: true,
            given_up,
            ..copy(replica, 20, "log-a")
        };
        let (_, plan) = lost_with(copy(replica, 15, "log-a"), gone);
        assert_eq!(primary_of(&plan), "c", "given up: {given_up}");
        assert_eq!(promote_refusal(&plan), None);
    }
}

/// A lost copy in a log that the primary's last report does not place
/// through it holds nothing back.
#[test]
fn a_lost_copy_in_another_log_holds_nothing_back() {
    let replica = ShardReplicaRole::Replica;
    let (_, plan) = lost_with(copy(replica, 15, "log-a"), copy(replica, 90, "log-x"));
    assert_eq!(primary_of(&plan), "c");
    assert_eq!(promote_refusal(&plan), None);
}

/// d's node signs on again, and a round comes before its first report: the
/// plane keeps d's last report, so it still promotes no one. After the report
/// d takes over.
#[test]
fn a_copy_signed_on_again_holds_back_until_it_reports() {
    let replica = ShardReplicaRole::Replica;
    let (plane, _) = lost_with(copy(replica, 15, "log-a"), copy(replica, 20, "log-a"));
    let d = register(&plane, "d", "http://d", "d", 11_000);
    let (plan, _) = plane.reconcile(false, 11_000).unwrap();
    assert_eq!(primary_of(&plan), "a");
    let reason = promote_refusal(&plan).expect("a refused promotion");
    assert!(
        reason.contains("node \"d\", signed on again and not reported since"),
        "{reason}"
    );
    report_replica(&plane, &d, copy(replica, 20, "log-a"), 11_100);
    let (plan, _) = plane.reconcile(false, 11_100).unwrap();
    assert_eq!(primary_of(&plan), "d");
}

/// d's node signs on again and is lost once more before it reports: c still
/// does not take over.
#[test]
fn a_copy_lost_again_before_its_report_still_holds_back() {
    let replica = ShardReplicaRole::Replica;
    let (plane, _) = lost_with(copy(replica, 15, "log-a"), copy(replica, 20, "log-a"));
    let c = register(&plane, "c", "http://c", "c", 11_000);
    report_replica(&plane, &c, copy(replica, 15, "log-a"), 11_000);
    register(&plane, "d", "http://d", "d", 11_000);
    renew(&plane, &c, 20_000);
    let (plan, _) = plane.reconcile(false, 21_500).unwrap();
    assert_eq!(primary_of(&plan), "a");
    let reason = promote_refusal(&plan).expect("a refused promotion");
    assert!(reason.contains("node \"d\", expired at"), "{reason}");
}

/// d is there and further, and its node is being emptied: d takes over, and
/// the emptying then moves the shard on.
#[test]
fn a_further_copy_on_a_node_being_emptied_takes_over() {
    let replica = ShardReplicaRole::Replica;
    let plane = plane();
    let [a, nc, nd] =
        ["a", "c", "d"].map(|id| register(&plane, id, &format!("http://{id}"), id, 0));
    report_replica(&plane, &a, copy(ShardReplicaRole::Primary, 15, "log-a"), 0);
    report_replica(&plane, &nc, copy(replica, 15, "log-a"), 0);
    report_replica(&plane, &nd, copy(replica, 20, "log-a"), 0);
    renew(&plane, &nc, 5_000);
    renew(&plane, &nd, 5_000);
    let drain = crate::pb::DrainNodeRequest {
        node_id: "d".into(),
        lease_token: nd.lease_token,
        ..Default::default()
    };
    plane.drain(drain, 5_000).unwrap();
    let (plan, _) = plane.reconcile(false, AFTER_THE_LEASES).unwrap();
    assert_eq!(primary_of(&plan), "d");
    assert_eq!(promote_refusal(&plan), None);
    let moves_on = plan.actions.iter().any(|it| {
        it.kind == PlacementActionKind::CopyReplica as i32 && it.reason == "graceful drain"
    });
    assert!(moves_on, "{:?}", plan.actions);
}

/// d's node comes back with two shards and reports the other one first, as an
/// agent reports one after the other, and the plane looks between: that report
/// says nothing of d's copy of s0, which still holds the takeover back.
#[test]
fn a_report_of_another_shard_does_not_stand_for_the_copy() {
    let replica = ShardReplicaRole::Replica;
    let (plane, _) = lost_with(copy(replica, 15, "log-a"), copy(replica, 20, "log-a"));
    let d = register(&plane, "d", "http://d", "d", 11_000);
    let other = replica_state("other", ShardReplicaRole::Primary, 3, 1, 0..=u64::MAX);
    report_replica(&plane, &d, other, 11_000);
    let (plan, _) = plane.reconcile(false, 11_000).unwrap();
    assert_eq!(primary_of(&plan), "a");
    report_replica(&plane, &d, copy(replica, 20, "log-a"), 11_001);
    let (plan, _) = plane.reconcile(false, 11_002).unwrap();
    assert_eq!(primary_of(&plan), "d");
}

/// `d` is further along than `c` and states that its copy has no name: its node
/// made it with a version before the names. Such a copy may be a real one, so it
/// holds the takeover back like any other, whether its node is there or lost. A
/// copy with the name of the shard, or one whose node says nothing of names,
/// takes over.
#[test]
fn a_further_copy_without_a_name_holds_the_takeover_back() {
    let replica = ShardReplicaRole::Replica;
    let cases = [
        (Some("first"), false, Some("d")),
        (None, false, Some("d")),
        (Some(""), false, None),
        (Some(""), true, None),
    ];
    for (name, lost, leads) in cases {
        let plane = plane();
        let [a, c, d] =
            ["a", "c", "d"].map(|id| register(&plane, id, &format!("http://{id}"), id, 0));
        let named = |role, at, name: Option<&str>| ShardReplicaState {
            first_log_id: name.map(Into::into),
            ..copy(role, at, "log-a")
        };
        report_replica(
            &plane,
            &a,
            named(ShardReplicaRole::Primary, 15, Some("first")),
            0,
        );
        report_replica(&plane, &c, named(replica, 15, Some("first")), 0);
        report_replica(&plane, &d, named(replica, 20, name), 0);
        plane.reconcile(false, 0).unwrap();
        renew(&plane, &c, 5_000);
        if !lost {
            renew(&plane, &d, 5_000);
        }
        let (plan, _) = plane.reconcile(false, AFTER_THE_LEASES).unwrap();
        let why = promote_refusal(&plan);
        match leads {
            Some(node) => assert_eq!(primary_of(&plan), node, "{name:?} lost {lost}: {why:?}"),
            None => {
                assert_eq!(primary_of(&plan), "a", "{name:?} lost {lost}");
                assert!(why.is_some_and(|it| it.contains("node \"d\"")), "{why:?}");
            }
        }
    }
}

/// The primary is lost while copies further along are each on a node being
/// emptied, with `d` and `e` as given: the copy with all that the others have
/// takes over, or none does.
fn emptied_with(d: ShardReplicaState, e: ShardReplicaState) -> ClusterPlan {
    let replica = ShardReplicaRole::Replica;
    let plane = plane();
    let [a, nc, nd, ne] =
        ["a", "c", "d", "e"].map(|id| register(&plane, id, &format!("http://{id}"), id, 0));
    report_replica(&plane, &a, copy(ShardReplicaRole::Primary, 15, "log-a"), 0);
    report_replica(&plane, &nc, copy(replica, 15, "log-a"), 0);
    report_replica(&plane, &nd, d, 0);
    report_replica(&plane, &ne, e, 0);
    for lease in [&nc, &nd, &ne] {
        renew(&plane, lease, 5_000);
    }
    for lease in [&nd, &ne] {
        let drain = crate::pb::DrainNodeRequest {
            node_id: lease.node_id.clone(),
            lease_token: lease.lease_token,
            ..Default::default()
        };
        plane.drain(drain, 5_000).unwrap();
    }
    plane.reconcile(false, AFTER_THE_LEASES).unwrap().0
}

/// `e` is further than `d`: `e` takes over, not `d`, which comes first and lacks
/// what `e` has.
#[test]
fn of_copies_on_nodes_being_emptied_the_one_with_all_takes_over() {
    let replica = ShardReplicaRole::Replica;
    let plan = emptied_with(copy(replica, 20, "log-a"), copy(replica, 22, "log-a"));
    assert_eq!(primary_of(&plan), "e", "{:?}", promote_refusal(&plan));
}

/// `d` states clock 20 of the primary's log with fewer rows than the primary's
/// last report: in one log that can't be all of them, so `d` does not take over.
#[test]
fn a_copy_on_a_node_being_emptied_with_fewer_rows_does_not_take_over() {
    let replica = ShardReplicaRole::Replica;
    let short = ShardReplicaState {
        rows: 10,
        ..copy(replica, 20, "log-a")
    };
    let plan = emptied_with(short, copy(replica, 15, "log-a"));
    assert_eq!(primary_of(&plan), "a", "{:?}", promote_refusal(&plan));
    assert!(promote_refusal(&plan).is_some_and(|it| it.contains("node \"d\"")));
}

/// Copies at one place in the log, each with some whole rows or parts of rows past it. The
/// one with the most takes over, though its node is being emptied or its removal is queued: a client
/// was told that they are stored.
#[test]
fn a_copy_that_is_to_go_takes_over_with_more_past_its_place() {
    use super::needed_copies::queue_removal;
    // The whole rows and the parts past the place of `b`, `c` and `d`. `b` stays.
    for (past, best) in [
        ([(0, 0), (2, 0), (1, 0)], "c"),
        ([(0, 0), (1, 0), (2, 0)], "d"),
        ([(2, 0), (2, 0), (2, 0)], "b"),
        ([(0, 0), (0, 2), (0, 1)], "c"),
        ([(1, 2), (1, 3), (1, 4)], "d"),
        ([(1, 4), (1, 4), (1, 4)], "b"),
    ] {
        // Whether `c` and `d` are on nodes being emptied; their removal is queued if not.
        for emptied in [[true, true], [true, false], [false, true], [false, false]] {
            let plane = plane();
            let a = register(&plane, "a", "http://a", "a", 0);
            report_replica(&plane, &a, copy(ShardReplicaRole::Primary, 15, "log-a"), 0);
            let nodes = ["b", "c", "d"].map(|id| register(&plane, id, "http://x", id, 0));
            for (node, (rows_past_position, parts_past_position)) in nodes.iter().zip(past) {
                let held = ShardReplicaState {
                    rows_past_position,
                    parts_past_position,
                    ..copy(ShardReplicaRole::Replica, 15, "log-a")
                };
                report_replica(&plane, node, held, 0);
                renew(&plane, node, 5_000);
            }
            for (node, is_emptied) in nodes[1..].iter().zip(emptied) {
                let drain = crate::pb::DrainNodeRequest {
                    node_id: node.node_id.clone(),
                    lease_token: node.lease_token,
                    ..Default::default()
                };
                match is_emptied {
                    true => plane.drain(drain, 5_000).unwrap(),
                    false => queue_removal(&plane, node, "s0"),
                }
            }
            let (plan, _) = plane.reconcile(false, AFTER_THE_LEASES).unwrap();
            let case = format!("{past:?}, emptied {emptied:?}");
            assert_eq!(
                primary_of(&plan),
                best,
                "{case}: {:?}",
                promote_refusal(&plan)
            );
        }
    }
}

/// A copy at clock 15 of the primary's log with `rows_past_position` whole rows past it.
fn with_rows_past(rows_past_position: u64) -> ShardReplicaState {
    ShardReplicaState {
        rows_past_position,
        rows: 15 + rows_past_position,
        ..copy(ShardReplicaRole::Replica, 15, "log-a")
    }
}

/// d stands where c does and reported two more whole rows past that place, then its node
/// is lost with the primary's. Those rows are confirmed like the records before them, so
/// the plane promotes no one and names them, and d takes over once it is back.
#[test]
fn a_lost_copy_with_more_rows_past_its_place_holds_the_takeover_back() {
    let (plane, plan) = lost_with(with_rows_past(1), with_rows_past(3));
    assert_eq!(primary_of(&plan), "a");
    let reason = promote_refusal(&plan).expect("a refused promotion");
    for part in [
        "the copy on node \"d\", expired at unix ms 10000",
        "reported as many records and 2 more whole rows past them",
        "ForcePromoteReplica",
    ] {
        assert!(reason.contains(part), "{part:?} in {reason}");
    }
    let d = register(&plane, "d", "http://d", "d", 11_000);
    // Before its first report, its last one still counts.
    let (plan, _) = plane.reconcile(false, 11_000).unwrap();
    assert_eq!(primary_of(&plan), "a");
    report_replica(&plane, &d, with_rows_past(3), 11_000);
    let (plan, _) = plane.reconcile(false, 11_000).unwrap();
    assert_eq!(primary_of(&plan), "d");
    assert_eq!(promote_refusal(&plan), None);
}

/// A copy at clock 15 with so many whole rows and so many parts past it.
fn with_past(rows_past_position: u64, parts_past_position: u64) -> ShardReplicaState {
    ShardReplicaState {
        parts_past_position,
        ..with_rows_past(rows_past_position)
    }
}

/// With as many whole rows past the place, the copy with more documents, vectors and
/// deletes there takes over. When it is the lost one, the plane names what it has more.
#[test]
fn parts_past_the_place_decide_between_copies_with_as_many_whole_rows() {
    for (c, d, best) in [
        ((0, 1), (0, 3), "d"),
        ((0, 3), (0, 1), "c"),
        ((2, 5), (2, 6), "d"),
        ((2, 4), (1, 9), "c"),
        ((1, 9), (2, 4), "d"),
    ] {
        let both = [with_past(c.0, c.1), with_past(d.0, d.1)];
        let plan = both_there(both.clone());
        assert_eq!(primary_of(&plan), best, "c {c:?}, d {d:?}");
        let [c_held, d_held] = both;
        let (_, plan) = lost_with(c_held, d_held);
        // `d` is lost with the primary: it holds `c` back when it has more.
        let expected = if best == "d" { "a" } else { "c" };
        assert_eq!(primary_of(&plan), expected, "c {c:?}, lost d {d:?}");
        if c.0 == d.0 && best == "d" {
            let reason = promote_refusal(&plan).expect("a refused promotion");
            let more = format!("{} more documents, vectors and deletes past", d.1 - c.1);
            for part in ["the copy on node \"d\"", &more, "ForcePromoteReplica"] {
                assert!(reason.contains(part), "{part:?} in {reason}");
            }
        }
    }
}

/// The plan after the primary of `c` and `d` is lost.
fn both_there(copies: [ShardReplicaState; 2]) -> ClusterPlan {
    let plane = plane();
    let a = register(&plane, "a", "http://a", "a", 0);
    report_replica(&plane, &a, copy(ShardReplicaRole::Primary, 15, "log-a"), 0);
    for (id, held) in ["c", "d"].into_iter().zip(copies) {
        let node = register(&plane, id, &format!("http://{id}"), id, 0);
        report_replica(&plane, &node, held, 0);
        renew(&plane, &node, 5_000);
    }
    plane.reconcile(false, AFTER_THE_LEASES).unwrap().0
}

/// A lost copy with as many or fewer rows past the same place holds nothing back, nor
/// does one with many rows past an earlier place: c has the records after it.
#[test]
fn a_lost_copy_without_more_rows_holds_nothing_back() {
    let behind = ShardReplicaState {
        rows_past_position: 9,
        ..copy(ShardReplicaRole::Replica, 15, "log-a")
    };
    let ahead = copy(ShardReplicaRole::Replica, 18, "log-a");
    for (c, d) in [
        (with_rows_past(2), with_rows_past(2)),
        (with_rows_past(2), with_rows_past(1)),
        (ahead, behind),
    ] {
        let (_, plan) = lost_with(c, d);
        assert_eq!(primary_of(&plan), "c", "{:?}", promote_refusal(&plan));
    }
}

/// c has the fewest rows past the place that all three share, `e` is lost, and `d` is on
/// a node being emptied: d takes over if it has all that e reported, or no one does.
#[test]
fn a_copy_being_emptied_takes_over_when_it_has_all_that_a_lost_one_has() {
    for (d_rows, e_rows, best) in [(2, 1, "d"), (2, 2, "d"), (1, 2, "a")] {
        let plane = plane();
        let [a, c, d, e] =
            ["a", "c", "d", "e"].map(|id| register(&plane, id, &format!("http://{id}"), id, 0));
        report_replica(&plane, &a, copy(ShardReplicaRole::Primary, 15, "log-a"), 0);
        report_replica(&plane, &c, with_rows_past(0), 0);
        report_replica(&plane, &d, with_rows_past(d_rows), 0);
        report_replica(&plane, &e, with_rows_past(e_rows), 0);
        renew(&plane, &c, 5_000);
        renew(&plane, &d, 5_000);
        let drain = crate::pb::DrainNodeRequest {
            node_id: d.node_id.clone(),
            lease_token: d.lease_token,
            ..Default::default()
        };
        plane.drain(drain, 5_000).unwrap();
        let (plan, _) = plane.reconcile(false, AFTER_THE_LEASES).unwrap();
        let refusal = promote_refusal(&plan);
        assert_eq!(primary_of(&plan), best, "{d_rows} {e_rows}: {refusal:?}");
    }
}

/// d has more whole rows past the place, its node is lost, signs on again and is being
/// emptied before it has reported: no one takes over until its report shows the rows.
#[test]
fn a_copy_back_on_a_node_being_emptied_takes_over_once_it_reports() {
    let (plane, _) = lost_with(with_rows_past(1), with_rows_past(3));
    let d = register(&plane, "d", "http://d", "d", 11_000);
    let drain = crate::pb::DrainNodeRequest {
        node_id: d.node_id.clone(),
        lease_token: d.lease_token,
        ..Default::default()
    };
    plane.drain(drain, 11_000).unwrap();
    let (plan, _) = plane.reconcile(false, 11_000).unwrap();
    assert_eq!(primary_of(&plan), "a");
    let reason = promote_refusal(&plan).expect("a refused promotion");
    assert!(
        reason.contains("signed on again and not reported since"),
        "{reason}"
    );
    report_replica(&plane, &d, with_rows_past(3), 11_000);
    let (plan, _) = plane.reconcile(false, 11_000).unwrap();
    assert_eq!(primary_of(&plan), "d", "{:?}", promote_refusal(&plan));
}

/// Both copies further than `c` are on nodes being emptied. At one place the one with more
/// past it takes over, and nothing past a place makes up for a record.
#[test]
fn of_further_copies_being_emptied_records_go_before_rows_past_them() {
    let at = |clock, rows_past_position, parts_past_position| ShardReplicaState {
        rows_past_position,
        parts_past_position,
        ..copy(ShardReplicaRole::Replica, clock, "log-a")
    };
    for (d, e, best) in [
        (at(20, 0, 0), at(20, 2, 0), "e"),
        (at(20, 2, 0), at(20, 0, 0), "d"),
        (at(20, 0, 0), at(17, 9, 0), "d"),
        (at(17, 9, 0), at(20, 0, 0), "e"),
        (at(20, 0, 1), at(20, 0, 2), "e"),
        (at(20, 0, 2), at(20, 0, 1), "d"),
        (at(20, 0, 0), at(17, 0, 9), "d"),
        (at(17, 0, 9), at(20, 0, 0), "e"),
    ] {
        let plan = emptied_with(d, e);
        assert_eq!(primary_of(&plan), best, "{:?}", promote_refusal(&plan));
    }
}
