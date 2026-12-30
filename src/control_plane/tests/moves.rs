//! A shard that moves, because its node is to be emptied or has too little
//! disk left: when the copy on the other node takes over.

use super::*;
use crate::pb::{ClusterPlan, PlacementAction};

const NOW: u64 = 200;
/// The leases of 100 have ended.
const EXPIRED: u64 = 10_100;

#[derive(Clone, Copy, Debug)]
enum Because {
    /// `a` is to be emptied.
    Drained,
    /// The disk of `a` is nearly full.
    Full,
}

/// `s0` moves from `a` to `c`.
struct Move {
    plane: DurableControlPlane,
    a: NodeLease,
    c: NodeLease,
    copy: PlacementAction,
}

/// The copy of `a`, which is closed for an action, or takes writes if that is 0.
fn on_a(closed_for: u64) -> ShardReplicaState {
    ShardReplicaState {
        closed_for,
        ..copy_of(ShardReplicaRole::Primary, 100)
    }
}

fn copy_of(role: ShardReplicaRole, rows: u64) -> ShardReplicaState {
    ShardReplicaState {
        slot_limit: Some(1 << 20),
        ..replica_state("s0", role, rows, 1, 0..=u64::MAX)
    }
}

impl Move {
    fn planned(because: Because) -> Self {
        let plane = DurableControlPlane::in_memory(ControlPolicy {
            replication_factor: 1,
            ..Default::default()
        });
        let [a, c] = ["a", "c"].map(|id| register(&plane, id, &format!("http://{id}"), id, 100));
        report_replica(&plane, &a, on_a(0), 100);
        let renewal = RenewNodeLeaseRequest {
            node_id: "a".into(),
            lease_token: a.lease_token,
            capacity: Some(NodeCapacity {
                disk_bytes: 1_000,
                used_disk_bytes: 900,
                ..Default::default()
            }),
            lease_ms: 10_000,
            ..Default::default()
        };
        match because {
            Because::Drained => drain(&plane, &a, 100),
            Because::Full => drop(plane.renew(renewal, 100).unwrap()),
        }
        let copy = only_action(&plane.reconcile(false, NOW).unwrap().0);
        assert_eq!(copy.kind(), PlacementActionKind::CopyReplica);
        assert_eq!((&*copy.source_node_id, &*copy.target_node_id), ("a", "c"));
        assert!(copy.hands_over, "{because:?}");
        Self { plane, a, c, copy }
    }

    /// What the plane says to a report of `a`.
    fn a_reports(&self, copy: ShardReplicaState, now: u64) -> Result<(), tonic::Status> {
        let report = ReportShardRequest {
            node_id: "a".into(),
            lease_token: self.a.lease_token,
            number: next_number(),
            replica: Some(copy),
            collection: String::new(),
        };
        self.plane.report(report, now)
    }

    /// The move under the number that it has now.
    fn planned_again(self) -> Self {
        let copy = only_action(&self.plan(NOW));
        assert_eq!((&*copy.source_node_id, &*copy.target_node_id), ("a", "c"));
        Self { copy, ..self }
    }

    fn plan(&self, now: u64) -> ClusterPlan {
        self.plane.reconcile(false, now).unwrap().0
    }

    fn primary(&self, now: u64) -> (String, u64) {
        let mut replicas = self.plan(now).replicas;
        replicas.retain(|copy| copy.role() == ShardReplicaRole::Primary);
        assert_eq!(replicas.len(), 1);
        (replicas[0].node_id.clone(), replicas[0].rows)
    }

    /// `c` says that it has a copy with `rows` rows, as `action` wants it.
    fn completed(&self, rows: u64, now: u64) -> Result<(), tonic::Status> {
        let copied = copy_of(ShardReplicaRole::Replica, rows);
        complete(&self.plane, &self.c, self.copy.action_id, vec![copied], now)
    }

    /// `a` gets a lease that says that there is to be another copy, and keeps none
    /// that says anything else. It ends when that of the beginning does.
    /// With one lease, and the next call says so.
    fn a_hears_of_the_copy(&self) {
        let mut heard = self.a.control_revision;
        for _ in 0..2 {
            let renewal = RenewNodeLeaseRequest {
                node_id: "a".into(),
                lease_token: self.a.lease_token,
                lease_ms: 10_000,
                grants_revision: heard,
                ..Default::default()
            };
            heard = self.plane.renew(renewal, 100).unwrap().control_revision;
        }
    }

    fn assert_a_removes_its_copy(&self, now: u64) {
        let removal = only_action(&self.plan(now));
        assert_eq!(removal.kind(), PlacementActionKind::DropReplica);
        assert_eq!(removal.target_node_id, "a");
    }
}

fn drain(plane: &DurableControlPlane, node: &NodeLease, now: u64) {
    let request = DrainNodeRequest {
        node_id: node.node_id.clone(),
        lease_token: node.lease_token,
        collection: String::new(),
    };
    plane.drain(request, now).unwrap();
}

fn only_action(plan: &ClusterPlan) -> PlacementAction {
    let [action] = &plan.actions[..] else {
        panic!("{plan:?}");
    };
    action.clone()
}

/// Until the move is completed, `a` can take writes that the copy lacks. It is
/// completed only after `a` has said that it takes none.
#[test]
fn a_shard_is_taken_over_with_the_completed_copy() {
    for because in [Because::Drained, Because::Full] {
        let it = Move::planned(because);
        // Another node could take a copy, too.
        register(&it.plane, "d", "http://d", "d", NOW);
        let ready = copy_of(ShardReplicaRole::Replica, 100);
        report_replica(&it.plane, &it.c, ready, NOW);
        let plan = it.plan(NOW);
        assert_eq!(only_action(&plan), it.copy, "{because:?}");
        assert_eq!(plan.refused_actions, []);
        assert_eq!(it.primary(NOW), ("a".into(), 100));

        for closed_for in [0, it.copy.action_id + 1] {
            it.a_reports(on_a(closed_for), NOW).unwrap();
            let early = it.completed(100, NOW).unwrap_err();
            assert!(early.message().contains("still takes writes"), "{early}");
        }
        let it = it.planned_again();
        it.a_reports(on_a(it.copy.action_id), NOW).unwrap();
        assert_eq!(it.primary(NOW), ("a".into(), 100));
        it.completed(99, NOW).unwrap_err();
        it.completed(100, NOW).unwrap();
        assert_eq!(it.primary(NOW), ("c".into(), 100));
        it.assert_a_removes_its_copy(NOW);
    }
}

/// `a` has other files or takes writes again, for all that the plane knows.
#[test]
fn what_a_said_before_it_registered_again_does_not_count() {
    let it = Move::planned(Because::Full);
    it.a_reports(on_a(it.copy.action_id), NOW).unwrap();
    let a = register(&it.plane, "a", "http://a", "a", NOW);
    it.completed(100, NOW).unwrap_err();
    let it = Move { a, ..it };
    it.a_reports(on_a(it.copy.action_id), NOW).unwrap();
    it.completed(100, NOW).unwrap();
    assert_eq!(it.primary(NOW), ("c".into(), 100));
}

/// `a` has let clients in again because `c` was away. That ends what it said
/// before, also when an older report of it comes later.
#[test]
fn a_shard_that_was_open_in_between_is_closed_anew() {
    let it = Move::planned(Because::Drained);
    let first = it.copy.action_id;
    it.a_reports(on_a(first), NOW).unwrap();
    it.a_reports(on_a(0), NOW).unwrap();
    let ended = it.completed(100, NOW).unwrap_err();
    assert!(ended.message().contains("not pending"), "{ended}");
    let it = it.planned_again();
    assert_ne!(it.copy.action_id, first);
    it.a_reports(on_a(first), NOW).unwrap();
    it.completed(100, NOW).unwrap_err();
    it.a_reports(on_a(it.copy.action_id), NOW).unwrap();
    it.completed(100, NOW).unwrap();
    assert_eq!(it.primary(NOW), ("c".into(), 100));
}

/// `a` goes by the plan from before `c` took over. It must not take a write now
/// that would go with its copy.
#[test]
fn a_copy_whose_shard_has_moved_stays_closed() {
    let it = Move::planned(Because::Drained);
    it.a_reports(on_a(it.copy.action_id), NOW).unwrap();
    it.completed(100, NOW).unwrap();
    let refused = it.a_reports(on_a(0), NOW).unwrap_err();
    assert!(refused.message().contains("has moved away"), "{refused}");
    it.a_reports(on_a(it.copy.action_id), NOW).unwrap();
    // Such a copy takes no writes, whatever its node still knows of the move.
    let damaged = ShardReplicaState {
        ready: false,
        closed: "a damaged file".into(),
        ..on_a(0)
    };
    it.a_reports(damaged, NOW).unwrap();
    it.a_reports(on_a(0), NOW).unwrap_err();
    assert_eq!(it.primary(NOW), ("c".into(), 100));
    it.assert_a_removes_its_copy(NOW);
    // Nor does one that `a` gets later, and that one has not moved away.
    let another = copy_of(ShardReplicaRole::Replica, 100);
    it.a_reports(another, NOW).unwrap();
}

/// `c` could not keep the shard, so it goes to `d` at once.
#[test]
fn a_shard_does_not_move_to_a_node_that_is_to_be_emptied() {
    for because in [Because::Drained, Because::Full] {
        let it = Move::planned(because);
        register(&it.plane, "d", "http://d", "d", NOW);
        it.a_reports(on_a(it.copy.action_id), NOW).unwrap();
        drain(&it.plane, &it.c, NOW);
        let copy = only_action(&it.plan(NOW));
        assert_eq!((&*copy.source_node_id, &*copy.target_node_id), ("a", "d"));
        assert_ne!(copy.action_id, it.copy.action_id);
        it.completed(100, NOW).unwrap_err();
        it.a_reports(on_a(0), NOW).unwrap();
        assert_eq!(it.primary(NOW), ("a".into(), 100));
    }
}

/// The files on `a` are lost for good (`give-up-copy`), so nothing more can come
/// from there: `c` goes on without the 10 records only `a` had.
#[test]
fn a_shard_whose_old_copy_is_removed_goes_on_with_the_new_one() {
    for because in [Because::Drained, Because::Full] {
        for is_closed in [false, true] {
            let it = Move::planned(because);
            let copied = copy_of(ShardReplicaRole::Replica, 90);
            report_replica(&it.plane, &it.c, copied, NOW);
            let closed_for = if is_closed { it.copy.action_id } else { 0 };
            it.a_reports(on_a(closed_for), NOW).unwrap();
            assert_eq!(it.primary(NOW), ("a".into(), 100));
            let removed = ShardReplicaState {
                ready: false,
                removed: true,
                given_up: true,
                ..on_a(closed_for)
            };
            it.a_reports(removed, NOW).unwrap();
            assert_eq!(it.primary(NOW), ("c".into(), 90));
            let forced = it.plan(NOW).forced_promotions;
            let given_up: Vec<_> = forced.iter().map(|it| it.records_given_up).collect();
            assert_eq!(given_up, [Some(10)]);
            assert_eq!(it.plan(NOW).actions, [], "{because:?}");
        }
    }
}

/// The copy on `b` was there before, and can lack the last rows. It takes over
/// like one that is made for that, and `c` needs none.
#[test]
fn a_node_that_is_emptied_hands_over_to_a_copy_that_is_there() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        ..Default::default()
    });
    let [a, b, _] =
        ["a", "b", "c"].map(|id| register(&plane, id, &format!("http://{id}"), id, 100));
    report_replica(&plane, &a, on_a(0), 100);
    let copied = |rows| copy_of(ShardReplicaRole::Replica, rows);
    report_replica(&plane, &b, copied(90), 100);
    assert_eq!(plane.reconcile(false, NOW).unwrap().0.actions, []);
    drain(&plane, &a, NOW);
    let plan = plane.reconcile(false, NOW).unwrap().0;
    let copy = only_action(&plan);
    assert!(copy.hands_over);
    assert_eq!((&*copy.source_node_id, &*copy.target_node_id), ("a", "b"));
    let is_primary = |copy: &&ShardReplicaState| copy.role() == ShardReplicaRole::Primary;
    let primary = |plan: &ClusterPlan| plan.replicas.iter().find(is_primary).unwrap().clone();
    assert_eq!(primary(&plan).node_id, "a");
    let done = |rows| complete(&plane, &b, copy.action_id, vec![copied(rows)], NOW);
    done(100).unwrap_err();
    report_replica(&plane, &a, on_a(copy.action_id), NOW);
    done(90).unwrap_err();
    done(100).unwrap();
    let now = primary(&plane.reconcile(false, NOW).unwrap().0);
    assert_eq!((&*now.node_id, now.rows), ("b", 100));
}

/// `b` is to take the shard over. It stays with that when the disk of `b` fills up
/// and `c` would be the better place, because one new node is enough.
#[test]
fn a_shard_is_handed_over_to_one_node_alone() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 3,
        ..Default::default()
    });
    let [a, b, c] =
        ["a", "b", "c"].map(|id| register(&plane, id, &format!("http://{id}"), id, 100));
    report_replica(&plane, &a, on_a(0), 100);
    for node in [&b, &c] {
        report_replica(&plane, node, copy_of(ShardReplicaRole::Replica, 100), 100);
    }
    drain(&plane, &a, NOW);
    let copy = only_action(&plane.reconcile(false, NOW).unwrap().0);
    assert_eq!(copy.target_node_id, "b");
    let renewal = RenewNodeLeaseRequest {
        node_id: "b".into(),
        lease_token: b.lease_token,
        capacity: Some(NodeCapacity {
            disk_bytes: 1_000,
            used_disk_bytes: 500,
            ..Default::default()
        }),
        lease_ms: 10_000,
        ..Default::default()
    };
    plane.renew(renewal, NOW).unwrap();
    let still = only_action(&plane.reconcile(false, NOW).unwrap().0);
    assert_eq!(still, copy);
}

/// The shard was to go to the copy on `b`, which is lost for good. `c` gets it.
#[test]
fn a_node_that_is_emptied_does_not_wait_for_a_lost_one() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        ..Default::default()
    });
    let [a, b, c] =
        ["a", "b", "c"].map(|id| register(&plane, id, &format!("http://{id}"), id, 100));
    report_replica(&plane, &a, on_a(0), 100);
    report_replica(&plane, &b, copy_of(ShardReplicaRole::Replica, 100), 100);
    drain(&plane, &a, NOW);
    let first = only_action(&plane.reconcile(false, NOW).unwrap().0);
    assert_eq!(first.target_node_id, "b");
    for node in [&a, &c] {
        let renewal = RenewNodeLeaseRequest {
            node_id: node.node_id.clone(),
            lease_token: node.lease_token,
            lease_ms: 10_000,
            ..Default::default()
        };
        plane.renew(renewal, EXPIRED - 1).unwrap();
    }
    let plan = plane.reconcile(false, EXPIRED).unwrap().0;
    let [_, copy] = &plan.actions[..] else {
        panic!("{:?}", plan.actions);
    };
    assert_eq!((&*copy.source_node_id, &*copy.target_node_id), ("a", "c"));
    report_replica(&plane, &a, on_a(copy.action_id), EXPIRED);
    let copied = vec![copy_of(ShardReplicaRole::Replica, 100)];
    complete(&plane, &c, copy.action_id, copied, EXPIRED).unwrap();
    // Nothing is left of the first one.
    let removal = only_action(&plane.reconcile(false, EXPIRED).unwrap().0);
    assert_eq!(removal.kind(), PlacementActionKind::DropReplica);
    assert_eq!(removal.target_node_id, "a");
}

/// `a` is lost while `c` is 10 records behind it: `c` does not take over, and
/// the plan says why. Once `c` has applied through what `a` last reported, it
/// gets the writes. The plane can't tell whether clients still reach `a`. So the
/// copy there goes only when `a` is back and has closed it, with the rows that
/// `c` has by then.
#[test]
fn a_ready_copy_takes_over_when_the_old_node_is_lost() {
    for (because, stays) in [
        (Because::Drained, false),
        (Because::Full, false),
        (Because::Drained, true),
    ] {
        let it = Move::planned(because);
        it.a_hears_of_the_copy();
        let c = register(&it.plane, "c", "http://c", "c", EXPIRED - 1);
        let behind = copy_of(ShardReplicaRole::Replica, 90);
        report_replica(&it.plane, &c, behind, EXPIRED - 1);
        assert_eq!(it.primary(EXPIRED - 1), ("a".into(), 100));
        assert_eq!(it.primary(EXPIRED), ("a".into(), 100));
        let mut waits = it.plan(EXPIRED).refused_actions;
        waits.retain(|it| it.kind() == PlacementActionKind::PromoteReplica);
        let [refused] = &waits[..] else {
            panic!("{waits:?}");
        };
        assert!(refused.reason.contains("10 records behind"), "{refused:?}");
        let ready = copy_of(ShardReplicaRole::Replica, 100);
        report_replica(&it.plane, &c, ready, EXPIRED);
        assert_eq!(it.primary(EXPIRED), ("c".into(), 100));
        assert_eq!(only_action(&it.plan(EXPIRED)), it.copy);
        let grown = copy_of(ShardReplicaRole::Primary, 105);
        report_replica(&it.plane, &c, grown, EXPIRED);
        let it = Move { c, ..it };
        it.completed(107, EXPIRED).unwrap_err();

        let a = register(&it.plane, "a", "http://a", "a", EXPIRED);
        let it = Move { a, ..it };
        if !stays {
            if matches!(because, Because::Drained) {
                drain(&it.plane, &it.a, EXPIRED);
            }
            it.a_reports(on_a(0), EXPIRED).unwrap();
            it.completed(107, EXPIRED).unwrap_err();
            it.a_reports(on_a(it.copy.action_id), EXPIRED).unwrap();
        }
        assert_eq!(only_action(&it.plan(EXPIRED)).hands_over, !stays);
        it.completed(107, EXPIRED).unwrap();
        // It has been the primary all the time, also before the plane goes over
        // its record.
        let held = it.plane.plan().unwrap().replicas;
        let is_primary = |copy: &ShardReplicaState| copy.role() == ShardReplicaRole::Primary;
        assert!(held
            .iter()
            .all(|copy| is_primary(copy) == (copy.node_id == "c")));
        assert_eq!(it.primary(EXPIRED), ("c".into(), 107));
        match stays {
            false => it.assert_a_removes_its_copy(EXPIRED),
            true => assert_eq!(it.plan(EXPIRED).actions, []),
        }
    }
}

/// `c` has taken the shard over from `a`, which is lost, and is to be emptied
/// itself. It still has to compare the rows, or a late one on `a` would go.
#[test]
fn a_move_stays_open_when_the_new_primary_is_to_be_emptied() {
    let it = Move::planned(Because::Drained);
    let c = register(&it.plane, "c", "http://c", "c", EXPIRED - 1);
    let ready = copy_of(ShardReplicaRole::Replica, 100);
    report_replica(&it.plane, &c, ready, EXPIRED - 1);
    assert_eq!(it.primary(EXPIRED), ("c".into(), 100));
    drain(&it.plane, &c, EXPIRED);
    assert_eq!(only_action(&it.plan(EXPIRED)), it.copy);
}

/// `a` has started again and builds an index. It has rows that `c` lacks, and
/// takes more. When it cannot open the shard, nothing of it can move.
#[test]
fn a_primary_that_is_not_ready_for_a_while_keeps_its_shard() {
    let it = Move::planned(Because::Drained);
    let copied = copy_of(ShardReplicaRole::Replica, 90);
    report_replica(&it.plane, &it.c, copied, NOW);
    for closed in ["", "a damaged file"] {
        let unready = ShardReplicaState {
            ready: false,
            closed: closed.into(),
            ..on_a(0)
        };
        it.a_reports(unready, NOW).unwrap();
        assert_eq!(only_action(&it.plan(NOW)), it.copy);
        assert_eq!(it.primary(NOW), ("a".into(), 100));
        it.completed(100, NOW).unwrap_err();
    }
    it.a_reports(on_a(it.copy.action_id), NOW).unwrap();
    it.completed(100, NOW).unwrap();
}

/// `s0` has moved from `a`, whose disk was full, to `c`, and `d` has a copy that
/// is 10 records behind. `a` removes its copy, as the plan asks. Before it says
/// so, `c` is away for longer than its lease, and the plane counts on `a` again.
/// No operator gave anything up: when `a` says that its copy is gone, `d` must
/// not take over without the 10 records, because `c` still has them.
#[test]
fn a_copy_that_the_plan_had_removed_is_not_given_up_by_an_operator() {
    let it = Move::planned(Because::Full);
    let d = register(&it.plane, "d", "http://d", "d", 5_000);
    report_replica(&it.plane, &d, copy_of(ShardReplicaRole::Replica, 90), 5_000);
    let it = it.planned_again();
    it.a_reports(on_a(it.copy.action_id), NOW).unwrap();
    it.completed(100, NOW).unwrap();
    assert_eq!(it.primary(NOW), ("c".into(), 100));
    let plan = it.plan(NOW);
    let mut removals = plan.actions.iter();
    assert!(removals
        .any(|one| one.kind() == PlacementActionKind::DropReplica && one.target_node_id == "a"));

    let renewal = RenewNodeLeaseRequest {
        node_id: "a".into(),
        lease_token: it.a.lease_token,
        lease_ms: 10_000,
        ..Default::default()
    };
    it.plane.renew(renewal, 5_000).unwrap();
    assert_eq!(it.primary(EXPIRED), ("a".into(), 100));
    // What the agent of `a` sends (`send_gone`), as it has removed the copy.
    let plan = it.plan(EXPIRED);
    let on_plan = plan.replicas.iter().find(|one| one.node_id == "a").unwrap();
    assert!(crate::node_agent::gone::is_missed("a", on_plan, &plan));
    let gone = ShardReplicaState {
        ready: false,
        removed: true,
        role: ShardReplicaRole::Replica as i32,
        ..on_plan.clone()
    };
    it.a_reports(gone, EXPIRED).unwrap();
    let plan = it.plan(EXPIRED);
    assert_eq!(plan.forced_promotions, [], "nobody gave a copy up");

    let c = register(&it.plane, "c", "http://c", "c", EXPIRED);
    report_replica(
        &it.plane,
        &c,
        copy_of(ShardReplicaRole::Primary, 100),
        EXPIRED,
    );
    assert_eq!(it.primary(EXPIRED), ("c".into(), 100));
}
