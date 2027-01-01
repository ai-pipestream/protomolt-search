//! Old copies with records of their own beside a new primary, and copies in a log apart
//! from it: none is counted, replaced or overwritten.

use super::*;

/// `a` leads in `log-a`, `b` and `c` follow; `a` is lost and `b` takes over, having
/// taken in `log-a` through clock 100. `c` signs on again and reports clock 110 of
/// `log-a`: it followed `a` further than `b` did, so it has records that `b` lacks.
/// `d` is free.
fn c_has_more_than_b(plane: &DurableControlPlane) -> NodeLease {
    let b = c_has_more_than_b_and_no_node_is_free(plane);
    join(plane, "d", BACK + 1);
    b
}

/// [`c_has_more_than_b`] without `d`.
fn c_has_more_than_b_and_no_node_is_free(plane: &DurableControlPlane) -> NodeLease {
    let [a, b, c] = ["a", "b", "c"].map(|id| join(plane, id, 0));
    report_replica(plane, &a, copy_of(Primary, 100, Some("log-a")), 1);
    report_replica(plane, &b, copy_of(Replica, 100, Some("log-a")), 1);
    report_replica(plane, &c, copy_of(Replica, 90, Some("log-a")), 1);
    renew(plane, &b, 9_000);
    assert_eq!(
        primary(&plane.reconcile(false, BACK).unwrap().0),
        ("b", 100)
    );
    let b_leads = took_in_log_a(copy_of(Primary, 150, Some("log-b")));
    report_replica(plane, &b, b_leads, BACK);
    let c = join(plane, "c", BACK);
    report_replica(plane, &c, copy_of(Replica, 110, Some("log-a")), BACK + 1);
    b
}

/// A copy of `b` is made on `d`, never on `c`, whether `b` is emptied or short of a
/// copy, round after round (second review of PR 412: a drain chose `c` every round).
#[test]
fn the_copy_goes_to_a_free_node_before_an_old_copy_with_records_of_its_own() {
    for drains in [true, false] {
        let plane = DurableControlPlane::in_memory(policy());
        let b = c_has_more_than_b(&plane);
        if drains {
            drain(&plane, &b);
        }
        for round in 0..3 {
            let plan = plane.reconcile(false, BACK + 2 + round).unwrap().0;
            let targets: Vec<_> = copies_planned(&plan)
                .into_iter()
                .map(|it| it.target_node_id)
                .collect();
            assert_eq!(targets, ["d"], "{drains}, round {round}");
        }
    }
}

/// `b` is emptied and no other node is free: the drain waits for an operator rather
/// than lay an image over `c`, whose node would turn it down, and the plan names `c`
/// and the way out.
#[test]
fn a_drain_lays_no_image_over_an_old_copy_with_records_of_its_own() {
    let plane = DurableControlPlane::in_memory(policy());
    let b = c_has_more_than_b_and_no_node_is_free(&plane);
    drain(&plane, &b);
    for round in 0..2 {
        let plan = plane.reconcile(false, BACK + 2 + round).unwrap().0;
        assert!(copies_planned(&plan).is_empty(), "round {round}: {plan:?}");
        let mut refused = plan.refused_actions.iter();
        let names_c = refused
            .any(|it| it.reason.contains("node \"c\"") && it.reason.contains("give-up-copy"));
        assert!(names_c, "round {round}: {:?}", plan.refused_actions);
    }
}

/// A copy planned on `c` by an older report of `c` is called off once `c` says that it
/// has records of its own, and `d` takes it (second review of PR 412).
#[test]
fn a_copy_planned_on_an_old_report_is_called_off() {
    let plane = DurableControlPlane::in_memory(policy());
    let [a, b, c] = ["a", "b", "c"].map(|id| join(&plane, id, 0));
    report_replica(&plane, &a, copy_of(Primary, 100, Some("log-a")), 1);
    report_replica(&plane, &b, copy_of(Replica, 100, Some("log-a")), 1);
    report_replica(&plane, &c, copy_of(Replica, 100, Some("log-a")), 1);
    renew(&plane, &b, 9_000);
    renew(&plane, &c, 9_000);
    plane.reconcile(false, BACK).unwrap();
    let b_leads = took_in_log_a(copy_of(Primary, 150, Some("log-b")));
    report_replica(&plane, &b, b_leads, BACK);
    let plan = plane.reconcile(false, BACK).unwrap().0;
    assert_eq!(action(&plan, CopyReplica).target_node_id, "c");
    report_replica(&plane, &c, copy_of(Replica, 110, Some("log-a")), BACK + 1);
    join(&plane, "d", BACK + 1);
    let plan = plane.reconcile(false, BACK + 2).unwrap().0;
    let targets: Vec<_> = copies_planned(&plan)
        .into_iter()
        .map(|it| it.target_node_id)
        .collect();
    assert_eq!(targets, ["d"]);
}

/// `b` hands its copy over and is to remove it, and the only other copy on record is
/// one made before `b` took over: the removal waits, since that copy lacks the rows
/// taken since (second review of PR 412, a random cluster lost 5 rows so).
#[test]
fn a_removal_does_not_count_on_a_copy_of_an_earlier_primary() {
    let it = Cluster::new("a", Some("log-b"), Some("log-a"));
    let mut state = it.plane.lock_state().unwrap();
    let held = state.replicas[&replica_key("s0", "b")].clone();
    let spec = ActionSpec {
        kind: DropReplica,
        peer_shard_id: String::new(),
        peer_source_generation: 0,
        target_node_id: "b".into(),
        target_generation: held.generation,
        reason: "capacity rebalance",
        child_slot_ranges: Vec::new(),
    };
    DurableControlPlane::push_action(&mut state, &held, spec).unwrap();
    let listed = state.actions.last().unwrap().clone();
    assert!(DurableControlPlane::drops_the_last_copy(&state, &listed));
}

/// `b` was restored from an older image and goes on in a log of its own, while `c`
/// stands further on in the log before: neither has all of the other. `c` is no copy of
/// `b` and takes no image. The plan names it in one line, with the way out: it would
/// stay on its node for good, also once `d` has the copy that the shard lacks.
#[test]
fn a_copy_in_a_log_apart_from_the_primary_is_neither_counted_nor_replaced() {
    for has_d in [true, false] {
        let plane = DurableControlPlane::in_memory(policy());
        let [b, c] = ["b", "c"].map(|id| join(&plane, id, 0));
        report_replica(&plane, &b, copy_of(Primary, 100, Some("log-a")), 1);
        report_replica(&plane, &c, copy_of(Replica, 100, Some("log-a")), 1);
        plane.reconcile(false, 2).unwrap();
        // `log-r` went on from `log-a` at record 100.
        let mut restored = copy_of(Primary, 80, Some("log-r"));
        restored.log_position.as_mut().unwrap().earlier = vec![crate::pb::LogEnd {
            log_id: "log-a".into(),
            end_clock: 100,
        }];
        report_replica(&plane, &c, copy_of(Replica, 110, Some("log-a")), 3);
        for _ in 0..2 {
            report_replica(&plane, &b, restored.clone(), 3);
        }
        if has_d {
            join(&plane, "d", 3);
        }
        for round in 0..2 {
            let plan = plane.reconcile(false, 4 + round).unwrap().0;
            let targets: Vec<_> = copies_planned(&plan)
                .into_iter()
                .map(|it| it.target_node_id)
                .collect();
            let wanted: &[&str] = if has_d { &["d"] } else { &[] };
            assert_eq!(targets, wanted, "{has_d}, round {round}");
            let refused = plan.refused_actions.iter();
            let names_c = |it: &&crate::pb::RefusedPlacementAction| {
                it.kind() == CopyReplica && it.reason.contains("node \"c\"")
            };
            let refused: Vec<_> = refused.filter(names_c).map(|it| &*it.reason).collect();
            let says = |what: &str| refused.iter().any(|it| it.contains(what));
            assert!(says("can't follow the log of its primary"), "{refused:?}");
            assert!(says("older image"), "{refused:?}");
            assert!(says("give-up-copy"), "{refused:?}");
            assert_eq!(refused.len(), 1, "{refused:?}");
        }
    }
}

/// The copy on `c`, made before `b` took over, comes back at the start of a log that
/// names no record. With no row it has nothing of its own and takes an image; with
/// rows (files of an older version, or a lost state file) it is kept like any old copy
/// that `b` is not shown to have every record of: no image is planned over it, and
/// the plan names it.
#[test]
fn a_copy_at_the_start_of_a_log_is_empty_only_without_rows() {
    for rows in [0, 80] {
        let plane = DurableControlPlane::in_memory(policy());
        c_has_more_than_b_and_no_node_is_free(&plane);
        let c = join(&plane, "c", BACK + 1);
        let mut start = copy_of(Replica, rows, Some("log-new"));
        start.log_position.as_mut().unwrap().clock = 0;
        report_replica(&plane, &c, start, BACK + 1);
        let plan = plane.reconcile(false, BACK + 2).unwrap().0;
        let targets: Vec<_> = copies_planned(&plan)
            .into_iter()
            .map(|it| it.target_node_id)
            .collect();
        let wanted: &[&str] = if rows == 0 { &["c"] } else { &[] };
        assert_eq!(targets, wanted, "{rows} rows: {plan:?}");
        let mut refused = plan.refused_actions.iter();
        let names_c = refused.any(|it| it.reason.contains("node \"c\""));
        assert_eq!(names_c, rows > 0, "{rows} rows: {:?}", plan.refused_actions);
    }
}

/// `b` took over from `a` at record 100, and `a` had written one more that no copy had.
/// `c` follows `b` and has every row of it. Then `b` is lost and `a` is back. The plane
/// waits: it cannot tell a takeover from an image among the logs that `b` took in, so
/// record 101 of `a` can be one that `b` had. Without `a`, `c` takes over.
#[test]
fn a_copy_past_where_the_lost_primary_took_its_log_in_holds_the_takeover_back() {
    for is_back in [true, false] {
        let plane = DurableControlPlane::in_memory(policy());
        let [a, b, c] = ["a", "b", "c"].map(|id| join(&plane, id, 0));
        report_replica(&plane, &a, copy_of(Primary, 100, Some("log-a")), 1);
        report_replica(&plane, &b, copy_of(Replica, 100, Some("log-a")), 1);
        report_replica(&plane, &c, copy_of(Replica, 90, Some("log-a")), 1);
        for node in [&b, &c] {
            renew(&plane, node, 9_000);
        }
        let plan = plane.reconcile(false, BACK).unwrap().0;
        assert_eq!(primary(&plan).0, "b");
        let led_by_b = |role| took_in_log_a(copy_of(role, 120, Some("log-b")));
        report_replica(&plane, &b, led_by_b(Primary), BACK);
        let copy = action(&plane.reconcile(false, BACK).unwrap().0, CopyReplica);
        assert_eq!(copy.target_node_id, "c");
        complete(&plane, &c, copy.action_id, vec![led_by_b(Replica)], BACK).unwrap();
        if is_back {
            let a = join(&plane, "a", LATER - 5_000);
            report_replica(
                &plane,
                &a,
                copy_of(Replica, 101, Some("log-a")),
                LATER - 5_000,
            );
        }
        renew(&plane, &c, LATER - 5_000);
        let plan = plane.reconcile(false, LATER).unwrap().0;
        let leads = if is_back { "b" } else { "c" };
        assert_eq!(primary(&plan).0, leads, "{:?}", plan.refused_actions);
        let mut refused = plan.refused_actions.iter();
        let waits_for_a = refused.any(|it| it.reason.contains("node \"a\""));
        assert_eq!(waits_for_a, is_back, "{:?}", plan.refused_actions);
    }
}
