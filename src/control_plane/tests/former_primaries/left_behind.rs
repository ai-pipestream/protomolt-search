//! Copies in a log that their primary has not gone on with: a compaction, a restore or a
//! backup laid in gave it another one, in the generation that the plane knows.

use super::*;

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

/// Every way to another log: the copy gets an image, and no search until it is in.
#[test]
fn a_copy_in_another_log_than_its_primary_gets_an_image() {
    let took_in = |it: &mut LogPosition| {
        it.took_in = vec![crate::pb::LogEnd {
            log_id: "log-a".into(),
            end_clock: 100,
        }];
    };
    let ways: [(&str, &dyn Fn(&mut LogPosition)); 3] = [
        ("took it in", &took_in),
        ("compacted", &compacted),
        ("names nothing of it", &|_| ()),
    ];
    for (way, change) in ways {
        let plane = DurableControlPlane::in_memory(policy());
        let [a, b] = a_and_b(&plane);
        report_replica(&plane, &a, a_in("log-new", change), 3);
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
/// left behind, and that no search goes to it.
#[test]
fn a_copy_that_is_left_behind_and_not_needed_is_named() {
    let plane = DurableControlPlane::in_memory(policy());
    let [a, _b] = a_and_b(&plane);
    let c = join(&plane, "c", 2);
    report_replica(&plane, &a, a_in("log-new", |_| ()), 3);
    let mut of_c = a_in("log-new", |_| ());
    of_c.role = Replica as i32;
    report_replica(&plane, &c, of_c, 3);
    let plan = plane.reconcile(false, 4).unwrap().0;
    assert!(copies_planned(&plan).is_empty(), "{plan:?}");
    assert_eq!(route(&plan).1, "c");
    let [refused] = &plan.refused_actions[..] else {
        panic!("{:?}", plan.refused_actions);
    };
    assert!(
        refused.reason.contains("on node \"b\" can't follow"),
        "{refused:?}"
    );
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
    report_replica(&plane, &a, restored, 3);
    let plan = plane.reconcile(false, 4).unwrap().0;
    let copies = copies_planned(&plan);
    assert_eq!(copies.len(), 1, "{plan:?}");
    assert_eq!(copies[0].target_node_id, "c");
    assert_eq!(route(&plan).1, "");
    let mut refused = plan.refused_actions.iter();
    let names_b = refused.any(|it| it.reason.contains("on node \"b\" can't follow"));
    assert!(names_b, "{:?}", plan.refused_actions);
}

/// `b` has the image of a compacted log, and the last report of `a` is from before the
/// compaction: the older report says nothing against the copy.
#[test]
fn a_copy_in_a_newer_log_than_its_primary_reported_counts() {
    let plane = DurableControlPlane::in_memory(policy());
    let [_a, b] = a_and_b(&plane);
    let mut of_b = a_in("log-new", compacted);
    of_b.role = Replica as i32;
    report_replica(&plane, &b, of_b, 3);
    let plan = plane.reconcile(false, 4).unwrap().0;
    assert!(copies_planned(&plan).is_empty(), "{plan:?}");
    assert!(plan.refused_actions.is_empty(), "{plan:?}");
    assert_eq!(route(&plan).1, "b");
}

/// `a` is to remove its copy, and `b` has the only other one: that does not stand for the
/// rows of `a` once it can't follow.
#[test]
fn a_removal_does_not_count_on_a_copy_that_is_left_behind() {
    let plane = DurableControlPlane::in_memory(policy());
    let [a, _b] = a_and_b(&plane);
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
    report_replica(&plane, &a, a_in("log-new", |_| ()), 3);
    assert!(waits());
}

/// The node of `a` is lost: whether `b` takes over is told by the rules for that, and the
/// plan does not speak of an image that nobody can send.
#[test]
fn a_copy_that_is_left_behind_is_named_only_while_its_primary_is_there() {
    let plane = DurableControlPlane::in_memory(policy());
    let [a, b] = a_and_b(&plane);
    report_replica(&plane, &a, a_in("log-new", |_| ()), 3);
    renew(&plane, &b, 9_000);
    let plan = plane.reconcile(false, BACK).unwrap().0;
    assert_eq!(primary(&plan).0, "a");
    let why: Vec<_> = plan.refused_actions.iter().map(|it| &*it.reason).collect();
    assert!(
        why.iter().any(|it| it.contains("not comparable")),
        "{why:?}"
    );
    assert!(!why.iter().any(|it| it.contains("can't follow")), "{why:?}");
}
