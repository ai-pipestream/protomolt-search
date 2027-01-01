//! Copies in a log that their primary has not gone on with: a compaction, a restore or a
//! backup laid in gave it another one, in the generation that the plane knows.

use super::*;

/// What another log says of the one before.
type Change = fn(&mut LogPosition);

/// `a` leads and `b` follows it in `log-a`, at clock 100 of generation 1.
fn a_and_b(plane: &DurableControlPlane) -> [NodeLease; 2] {
    let [a, b] = ["a", "b"].map(|id| join(plane, id, 0));
    report_replica(plane, &a, copy_of(Primary, 100, Some("log-a")), 1);
    report_replica(plane, &b, copy_of(Replica, 100, Some("log-a")), 1);
    let plan = plane.reconcile(false, 2).unwrap().0;
    assert!(copies_planned(&plan).is_empty(), "{plan:?}");
    assert_eq!(route(&plan).1, "b");
    [a, b]
}

/// `a` reports `copy` twice, the second time surely after what `b` said before.
fn speaks(plane: &DurableControlPlane, a: &NodeLease, copy: ShardReplicaState) {
    for _ in 0..2 {
        report_replica(plane, a, copy.clone(), 3);
    }
}

/// The copy of `a` in `log`, which `change` completes.
fn a_in(log: &str, change: impl FnOnce(&mut LogPosition)) -> ShardReplicaState {
    let mut copy = copy_of(Primary, 120, Some(log));
    change(copy.log_position.as_mut().unwrap());
    copy
}

/// The log was made from `log-a` by a compaction that read it to clock 100.
fn compacted(it: &mut LogPosition) {
    it.wal_generation += 1;
    it.made_from = Some(crate::pb::LogOrigin {
        log_id: "log-a".into(),
        wal_generation: 1,
        end_clock: Some(100),
        clock: Some(90),
        ..Default::default()
    });
}

/// Every way to another log that has all of the one before: the copy gets an image, and no
/// search until it is in.
#[test]
fn a_copy_in_another_log_than_its_primary_gets_an_image() {
    let took_in = |it: &mut LogPosition| {
        it.took_in = vec![crate::pb::LogEnd {
            log_id: "log-a".into(),
            end_clock: 100,
        }];
    };
    let ways: [(&str, Change); 2] = [("took it in", took_in), ("compacted", compacted)];
    for (way, change) in ways {
        let plane = DurableControlPlane::in_memory(policy());
        let [a, b] = a_and_b(&plane);
        speaks(&plane, &a, a_in("log-new", change));
        let plan = plane.reconcile(false, 4).unwrap().0;
        let copies = copies_planned(&plan);
        assert_eq!(copies.len(), 1, "{way}: {plan:?}");
        assert_eq!(copies[0].target_node_id, "b", "{way}");
        assert!(
            copies[0].reason.contains("can't follow"),
            "{way}: {copies:?}"
        );
        assert_eq!(route(&plan).1, "", "{way}");
        assert!(plan.refused_actions.is_empty(), "{way}: {plan:?}");

        // The image is in: `b` stands in the new log and has all of it.
        let mut of_b = a_in("log-new", change);
        of_b.role = Replica as i32;
        report_replica(&plane, &b, of_b, 5);
        let plan = plane.reconcile(false, 6).unwrap().0;
        assert_eq!(route(&plan).1, "b", "{way}");
    }
}

/// A restart gives the log another name too, and the log goes on: whoever of the two
/// reports first, the copy follows.
#[test]
fn a_copy_goes_on_over_a_restart_of_its_primary() {
    let again = |clock: u64, role: ShardReplicaRole| {
        let mut copy = a_in("log-again", |it| {
            it.clock = clock;
            it.earlier = vec![crate::pb::LogEnd {
                log_id: "log-a".into(),
                end_clock: 100,
            }];
        });
        copy.role = role as i32;
        copy
    };
    for copy_is_first in [false, true] {
        let plane = DurableControlPlane::in_memory(policy());
        let [a, b] = a_and_b(&plane);
        match copy_is_first {
            true => report_replica(&plane, &b, again(110, Replica), 3),
            false => report_replica(&plane, &a, again(120, Primary), 3),
        }
        let plan = plane.reconcile(false, 4).unwrap().0;
        assert!(
            copies_planned(&plan).is_empty(),
            "{copy_is_first}: {plan:?}"
        );
        assert_eq!(route(&plan).1, "b", "{copy_is_first}");
    }
}

/// `c` has a whole copy, so `b` is not needed as one. The plan still says that it is
/// left behind with its rows, and that no search goes to it. It has nothing that `a` lacks,
/// so nobody has to do anything about it. A copy that is not ready, as one that its node has
/// removed, is not named so.
#[test]
fn a_copy_that_is_left_behind_and_not_needed_is_named() {
    let plane = DurableControlPlane::in_memory(policy());
    let [a, b] = a_and_b(&plane);
    let mut of_b = copy_of(Replica, 100, Some("log-a"));
    of_b.tombstones = 3;
    report_replica(&plane, &b, of_b.clone(), 2);
    let c = join(&plane, "c", 2);
    speaks(&plane, &a, a_in("log-new", compacted));
    let mut of_c = a_in("log-new", compacted);
    of_c.role = Replica as i32;
    report_replica(&plane, &c, of_c, 3);
    let plan = plane.reconcile(false, 4).unwrap().0;
    assert!(copies_planned(&plan).is_empty(), "{plan:?}");
    assert_eq!(route(&plan).1, "c");
    let [refused] = &plan.refused_actions[..] else {
        panic!("{:?}", plan.refused_actions);
    };
    for said in ["on node \"b\" can't follow", "its 97 rows"] {
        assert!(refused.reason.contains(said), "{said}: {refused:?}");
    }
    assert!(!refused.reason.contains("give-up-copy"), "{refused:?}");
    for is_removed in [false, true] {
        of_b.ready = false;
        of_b.removed = is_removed;
        report_replica(&plane, &b, of_b.clone(), 5);
        let plan = plane.reconcile(false, 6).unwrap().0;
        assert!(plan.refused_actions.is_empty(), "{is_removed}: {plan:?}");
    }
}

/// While no primary is on record there is none to follow: only a copy made before the last
/// one took over is known to be out of date.
#[test]
fn without_a_primary_a_copy_counts_unless_an_earlier_one_made_it() {
    let plane = DurableControlPlane::in_memory(policy());
    a_and_b(&plane);
    let mut state = plane.lock_state().unwrap();
    state.replicas.remove(&replica_key("s0", "a")).unwrap();
    let mut of_b = state.replicas[&replica_key("s0", "b")].clone();
    for is_outdated in [false, true] {
        of_b.is_of_an_earlier_primary = is_outdated;
        let counts = DurableControlPlane::follows_its_primary(&state, &of_b);
        assert_eq!(counts, !is_outdated);
    }
}

/// `a` was restored from an older image: its log went on from `log-a` at clock 90, and `b`
/// has ten records past that. No image goes over it, `c` takes the copy, and the plan
/// says what becomes of `b`.
#[test]
fn a_copy_past_a_restored_primary_is_named_while_another_node_takes_the_copy() {
    let plane = DurableControlPlane::in_memory(policy());
    let [a, _b] = a_and_b(&plane);
    join(&plane, "c", 2);
    let restored = a_in("log-new", |it| {
        it.earlier = vec![crate::pb::LogEnd {
            log_id: "log-a".into(),
            end_clock: 90,
        }];
    });
    speaks(&plane, &a, restored);
    let plan = plane.reconcile(false, 4).unwrap().0;
    let copies = copies_planned(&plan);
    assert_eq!(copies.len(), 1, "{plan:?}");
    assert_eq!(copies[0].target_node_id, "c");
    assert_eq!(route(&plan).1, "");
    let mut refused = plan.refused_actions.iter();
    let names_b = refused.any(|it| it.reason.contains("on node \"b\" can't follow"));
    assert!(names_b, "{:?}", plan.refused_actions);
}

/// `a` was restored from a backup whose log names nothing of the one that `b` reads, or
/// goes on from an earlier place in the log that both come from. Nothing shows that `a` has
/// every record of `b`, whose node would turn an image down and call the copy not ready: so
/// none is planned, and `b` can still be forced to lead.
#[test]
fn a_copy_that_can_have_more_than_a_restored_primary_gets_no_image() {
    let end = |end_clock| crate::pb::LogEnd {
        log_id: "log-a".into(),
        end_clock,
    };
    for has_one_origin in [false, true] {
        let plane = DurableControlPlane::in_memory(policy());
        let [a, b] = a_and_b(&plane);
        let mut restored = a_in("log-new", |_| ());
        if has_one_origin {
            report_replica(&plane, &b, b_at(110, true), 3);
            restored.log_position.as_mut().unwrap().earlier = vec![end(90)];
        }
        speaks(&plane, &a, restored);
        let plan = plane.reconcile(false, 4).unwrap().0;
        assert!(
            copies_planned(&plan).is_empty(),
            "{has_one_origin}: {plan:?}"
        );
        assert_eq!(route(&plan).1, "", "{has_one_origin}");
        let refused = plan.refused_actions.iter();
        let says_how = refused.filter(|it| it.reason.contains("give-up-copy --"));
        let said = says_how.count();
        assert_eq!(said, 1, "{has_one_origin}: {:?}", plan.refused_actions);
        let mut refused = plan.refused_actions.iter();
        let why = "stands in a log that the primary's does not place";
        assert!(refused.any(|it| it.reason.contains(why)), "{plan:?}");
        let mut copies = plan.replicas.iter();
        assert!(copies.any(|it| it.node_id == "b" && it.ready), "{plan:?}");
    }
}

/// `b` has the image of a compacted log, and the last report of `a` is from before the
/// compaction: the older report says nothing against the copy.
#[test]
fn a_copy_in_a_newer_log_than_its_primary_reported_counts() {
    let plane = DurableControlPlane::in_memory(policy());
    let [_a, b] = a_and_b(&plane);
    let mut of_b = a_in("log-new", compacted);
    of_b.role = Replica as i32;
    report_replica(&plane, &b, of_b.clone(), 3);
    let plan = plane.reconcile(false, 4).unwrap().0;
    assert!(copies_planned(&plan).is_empty(), "{plan:?}");
    assert!(plan.refused_actions.is_empty(), "{plan:?}");
    assert_eq!(route(&plan).1, "b");

    // Its log has nothing that the one of `a` lacks: once the copy is not ready, the
    // image of `a` may go over it.
    of_b.ready = false;
    report_replica(&plane, &b, of_b, 5);
    let copies = copies_planned(&plane.reconcile(false, 6).unwrap().0);
    assert_eq!(copies.len(), 1, "{copies:?}");
    assert_eq!(copies[0].target_node_id, "b");
}

/// `b` gets its copy for a move, after a compaction that the plane has not heard of: its
/// log is none that the last report of `a` knows, and the two name nothing of each other.
/// The move goes on, and `b` is not named, until `a` has said where it stands. If that is
/// another log still, the move is called off. All that goes for a copy that is not ready
/// yet, too, which gets no search.
#[test]
fn a_move_goes_on_while_the_primary_has_not_reported_since() {
    for (is_ready, is_restored) in [(true, false), (true, true), (false, false), (false, true)] {
        let plane = DurableControlPlane::in_memory(policy());
        let [a, b] = a_and_b(&plane);
        let request = DrainNodeRequest {
            node_id: "a".into(),
            lease_token: a.lease_token,
            collection: String::new(),
        };
        let moves = |plan: &ClusterPlan| {
            let copies = copies_planned(plan);
            copies
                .iter()
                .map(|it| it.target_node_id.clone())
                .collect::<Vec<_>>()
        };
        plane.drain(request, 3).unwrap();
        let plan = plane.reconcile(false, 3).unwrap().0;
        assert_eq!(moves(&plan), ["b"]);
        let in_new = |role, log| {
            let mut copy = a_in(log, |it| it.wal_generation += 1);
            copy.role = role as i32;
            copy.ready = is_ready || role == Primary;
            copy
        };
        report_replica(&plane, &b, in_new(Replica, "log-new"), 3);
        for _ in 0..2 {
            let plan = plane.reconcile(false, 4).unwrap().0;
            assert_eq!(moves(&plan), ["b"], "{plan:?}");
            assert!(plan.refused_actions.is_empty(), "{plan:?}");
            assert_eq!(route(&plan).1 == "b", is_ready, "{plan:?}");
        }
        let log = ["log-new", "log-of-a-backup"][usize::from(is_restored)];
        speaks(&plane, &a, in_new(Primary, log));
        let plan = plane.reconcile(false, 5).unwrap().0;
        assert_eq!(moves(&plan).is_empty(), is_restored, "{plan:?}");
        let mut refused = plan.refused_actions.iter();
        let is_named = refused.any(|it| it.reason.contains("give-up-copy --"));
        assert_eq!(is_named, is_restored, "{plan:?}");
    }
}

/// A move is called off at once, with no further report of `a`, when `b` says that it
/// keeps its rows, or stands past where the log of `a` went on from the log of `b`.
#[test]
fn a_move_onto_a_copy_that_keeps_its_rows_does_not_wait_for_the_primary() {
    let keeps = || ShardReplicaState {
        role: Replica as i32,
        ready: false,
        keeps_its_rows: true,
        ..a_in("log-new", |it| it.wal_generation += 1)
    };
    let stands_past = || ShardReplicaState {
        role: Replica as i32,
        ..a_in("log-a", |it| it.clock = 120)
    };
    let ways: [(&str, fn() -> ShardReplicaState); 2] =
        [("keeps its rows", keeps), ("stands past", stands_past)];
    for (way, of_b) in ways {
        let plane = DurableControlPlane::in_memory(policy());
        let [a, b] = a_and_b(&plane);
        let went_on = took_in_log_a(a_in("log-b", |_| {}));
        speaks(&plane, &a, went_on);
        let plan = plane.reconcile(false, 3).unwrap().0;
        assert_eq!(copies_planned(&plan).len(), 1, "{way}: {plan:?}");
        report_replica(&plane, &b, of_b(), 3);
        let plan = plane.reconcile(false, 4).unwrap().0;
        assert!(copies_planned(&plan).is_empty(), "{way}: {plan:?}");
    }
}

/// `a` is to remove its copy, and `b` has the only other one: that does not stand for the
/// rows of `a` once it can't follow. It does while it only reads on ahead of what the
/// plane last heard of `a`.
#[test]
fn a_removal_does_not_count_on_a_copy_that_is_left_behind() {
    let plane = DurableControlPlane::in_memory(policy());
    let [a, b] = a_and_b(&plane);
    let waits = || {
        let mut state = plane.lock_state().unwrap();
        let held = state.replicas[&replica_key("s0", "a")].clone();
        let spec = ActionSpec {
            kind: DropReplica,
            peer_shard_id: String::new(),
            peer_source_generation: 0,
            target_node_id: "a".into(),
            target_generation: held.generation,
            reason: "capacity rebalance",
            child_slot_ranges: Vec::new(),
        };
        DurableControlPlane::push_action(&mut state, &held, spec).unwrap();
        let listed = state.actions.last().unwrap().clone();
        let waits = DurableControlPlane::drops_the_last_copy(&state, &listed);
        state.actions.pop();
        waits
    };
    assert!(!waits());
    report_replica(&plane, &b, b_at(110, false), 3);
    assert!(!waits());
    for of_a_since in [1, 2] {
        report_replica(&plane, &a, copy_of(Primary, 100, Some("log-a")), 3);
        assert_eq!(waits(), of_a_since == 2);
    }
    report_replica(&plane, &a, a_in("log-a", |_| ()), 3);
    assert!(!waits());
    // The first report of another log can be from before `b` stood here. Until the next
    // one tells, no removal counts on `b`.
    report_replica(&plane, &b, b_at(115, false), 3);
    assert!(!waits());
    report_replica(&plane, &a, a_in("log-new", |_| ()), 3);
    assert!(waits());
}

/// The copy of `b` in `log-a` or in the log that went on from it at clock 100.
fn b_at(clock: u64, is_restarted: bool) -> ShardReplicaState {
    let mut copy = a_in(["log-a", "log-again"][usize::from(is_restarted)], |it| {
        it.clock = clock;
        if is_restarted {
            it.earlier = vec![crate::pb::LogEnd {
                log_id: "log-a".into(),
                end_clock: 100,
            }];
        }
    });
    copy.role = Replica as i32;
    copy
}

/// `b` reports that it has read on, and `a` reports less: the first time that can be from
/// before, the second time `a` has lost records that `b` has. No image goes over them,
/// and `b` counts again once `a` has them back.
#[test]
fn a_copy_past_the_end_of_its_primary_is_left_behind_once_that_has_spoken() {
    let leads_at = |clock| copy_of(Primary, clock, Some("log-a"));
    for is_restarted in [false, true] {
        let plane = DurableControlPlane::in_memory(policy());
        let [a, b] = a_and_b(&plane);
        report_replica(&plane, &b, b_at(110, is_restarted), 3);
        let counts = |step: &str| {
            let plan = plane.reconcile(false, 4).unwrap().0;
            assert!(copies_planned(&plan).is_empty(), "{step}: {plan:?}");
            assert!(plan.refused_actions.is_empty(), "{step}: {plan:?}");
            assert_eq!(route(&plan).1, "b", "{step}");
        };
        counts("no report of a since");
        report_replica(&plane, &a, leads_at(90), 3);
        counts("one report of a since");
        // `b` says the same again, which takes nothing from what `a` has said.
        report_replica(&plane, &b, b_at(110, is_restarted), 3);
        report_replica(&plane, &a, leads_at(90), 3);
        let plan = plane.reconcile(false, 4).unwrap().0;
        assert!(copies_planned(&plan).is_empty(), "{plan:?}");
        assert_eq!(route(&plan).1, "");
        let mut refused = plan.refused_actions.iter();
        let names_b = refused.any(|it| it.reason.contains("on node \"b\" can't follow"));
        assert!(names_b, "{:?}", plan.refused_actions);
        let mut refused = plan.refused_actions.iter();
        assert!(refused.any(|it| it.reason.contains("past the end of the primary's log")));

        let whole = ShardReplicaState {
            role: Primary as i32,
            ..b_at(110, is_restarted)
        };
        report_replica(&plane, &a, whole, 5);
        counts("a has them back");
    }
}

/// Under steady writes each of the two is ahead of what the plane last heard of the
/// other. The reports of `a` from before `b` read on say nothing of where `b` is now.
#[test]
fn a_copy_that_reads_on_is_not_measured_by_older_reports() {
    let plane = DurableControlPlane::in_memory(policy());
    let [a, b] = a_and_b(&plane);
    for clock in (110..200).step_by(10) {
        report_replica(&plane, &a, copy_of(Primary, clock - 1, Some("log-a")), 3);
        report_replica(&plane, &a, copy_of(Primary, clock - 1, Some("log-a")), 3);
        report_replica(&plane, &b, b_at(clock, false), 3);
        let plan = plane.reconcile(false, 4).unwrap().0;
        assert!(copies_planned(&plan).is_empty(), "{plan:?}");
        assert!(plan.refused_actions.is_empty(), "{plan:?}");
        assert_eq!(route(&plan).1, "b");
    }
}
