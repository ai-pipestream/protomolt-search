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

fn on_a(takes_no_writes: bool) -> ShardReplicaState {
    ShardReplicaState {
        takes_no_writes,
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
        report_replica(&plane, &a, on_a(false), 100);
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

        let early = it.completed(100, NOW).unwrap_err();
        assert!(early.message().contains("still takes writes"), "{early}");
        report_replica(&it.plane, &it.a, on_a(true), NOW);
        assert_eq!(it.primary(NOW), ("a".into(), 100));
        it.completed(99, NOW).unwrap_err();
        it.completed(100, NOW).unwrap();
        assert_eq!(it.primary(NOW), ("c".into(), 100));
        it.assert_a_removes_its_copy(NOW);
    }
}

/// A node that starts again takes writes until it sees the plan.
#[test]
fn what_a_said_before_it_registered_again_does_not_count() {
    let it = Move::planned(Because::Full);
    report_replica(&it.plane, &it.a, on_a(true), NOW);
    let a = register(&it.plane, "a", "http://a", "a", NOW);
    it.completed(100, NOW).unwrap_err();
    report_replica(&it.plane, &a, on_a(false), NOW);
    it.completed(100, NOW).unwrap_err();
    report_replica(&it.plane, &a, on_a(true), NOW);
    it.completed(100, NOW).unwrap();
    assert_eq!(it.primary(NOW), ("c".into(), 100));
}

/// Nothing is left to wait for when `a` is lost. `c` gets the writes at once,
/// and completes the copy after that with the rows that it has by then.
#[test]
fn a_ready_copy_takes_over_when_the_old_node_is_lost() {
    for back_as in [None, Some(false), Some(true)] {
        let it = Move::planned(Because::Drained);
        let c = register(&it.plane, "c", "http://c", "c", EXPIRED - 1);
        report_replica(
            &it.plane,
            &c,
            copy_of(ShardReplicaRole::Replica, 90),
            EXPIRED - 1,
        );
        assert_eq!(it.primary(EXPIRED - 1), ("a".into(), 100));
        assert_eq!(it.primary(EXPIRED), ("c".into(), 90));
        let left = only_action(&it.plan(EXPIRED));
        assert_eq!(left.action_id, it.copy.action_id);
        assert!(!left.hands_over);
        report_replica(
            &it.plane,
            &c,
            copy_of(ShardReplicaRole::Primary, 95),
            EXPIRED,
        );
        if let Some(is_emptied) = back_as {
            let a = register(&it.plane, "a", "http://a", "a", EXPIRED);
            if is_emptied {
                drain(&it.plane, &a, EXPIRED);
                assert!(!only_action(&it.plan(EXPIRED)).hands_over);
            }
        }
        let it = Move { c, ..it };
        it.completed(97, EXPIRED).unwrap();
        // It has been the primary all the time, also before the plane goes over
        // its record.
        let held = it.plane.plan().unwrap().replicas;
        let is_primary = |copy: &ShardReplicaState| copy.role() == ShardReplicaRole::Primary;
        assert!(held
            .iter()
            .all(|copy| is_primary(copy) == (copy.node_id == "c")));
        assert_eq!(it.primary(EXPIRED), ("c".into(), 97));
        // One that is back keeps its copy, as after every loss.
        match back_as {
            None | Some(true) => it.assert_a_removes_its_copy(EXPIRED),
            Some(false) => assert_eq!(it.plan(EXPIRED).actions, []),
        }
    }
}

/// `a` has started again and builds an index. It has rows that `c` lacks, and
/// takes more. When it cannot open the shard, nothing of it can move.
#[test]
fn a_primary_that_is_not_ready_for_a_while_keeps_its_shard() {
    let it = Move::planned(Because::Drained);
    let copied = copy_of(ShardReplicaRole::Replica, 90);
    report_replica(&it.plane, &it.c, copied, NOW);
    let unready = |closed: &str| ShardReplicaState {
        ready: false,
        closed: closed.into(),
        ..on_a(false)
    };
    report_replica(&it.plane, &it.a, unready(""), NOW);
    assert_eq!(only_action(&it.plan(NOW)), it.copy);
    assert_eq!(it.primary(NOW), ("a".into(), 100));
    report_replica(&it.plane, &it.a, unready("a damaged file"), NOW);
    let actions = it.plan(NOW).actions;
    assert!(actions.iter().all(|it| !it.hands_over), "{actions:?}");
    assert_eq!(it.primary(NOW).0, "a");
    report_replica(&it.plane, &it.a, on_a(true), NOW);
    assert!(only_action(&it.plan(NOW)).hands_over);
}
