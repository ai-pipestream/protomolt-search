//! Copies that a node has and could not open. A closed replica counts as lost.
//! A closed primary keeps its place: it can have writes that no other copy has.

use super::*;
use crate::pb::{ClusterPlan, PlanBalanceRequest};

const REASON: &str = "WAL manifest: garbage";
const NOW: u64 = 100;

fn copy_of(shard: &str, role: ShardReplicaRole) -> ShardReplicaState {
    ShardReplicaState {
        slot_limit: Some(1 << 20),
        ..replica_state(shard, role, 10, 1, 0..=u64::MAX)
    }
}

/// `copy` as its node reports it once it is closed.
fn closed(copy: &ShardReplicaState) -> ShardReplicaState {
    ShardReplicaState {
        ready: false,
        closed: REASON.into(),
        ..copy.clone()
    }
}

/// `s0` has its primary on `a` and a copy on `b`, as `policy` asks for.
struct Pair {
    plane: DurableControlPlane,
    a: NodeLease,
    b: NodeLease,
}

impl Pair {
    fn new(policy: ControlPolicy) -> Self {
        let plane = DurableControlPlane::in_memory(ControlPolicy {
            replication_factor: 2,
            ..policy
        });
        let [a, b] = ["a", "b"].map(|id| join(&plane, id));
        report_replica(&plane, &a, copy_of("s0", ShardReplicaRole::Primary), NOW);
        report_replica(&plane, &b, copy_of("s0", ShardReplicaRole::Replica), NOW);
        let pair = Self { plane, a, b };
        assert_eq!(pair.routes(), [("http://a", Some("http://b"))].map(owned));
        assert_eq!(pair.queued(), []);
        pair
    }

    fn plan(&self) -> ClusterPlan {
        self.plane.reconcile(false, NOW).unwrap().0
    }

    fn routes(&self) -> Vec<(String, Option<String>)> {
        let routes = self.plan().topology.into_iter();
        let replica = |addr: String| (!addr.is_empty()).then_some(addr);
        routes.map(|it| (it.addr, replica(it.replica))).collect()
    }

    /// The kind and the target of each action.
    fn queued(&self) -> Vec<(PlacementActionKind, String)> {
        let actions = self.plan().actions.into_iter();
        actions.map(|it| (it.kind(), it.target_node_id)).collect()
    }

    /// What the plan says it cannot do for `s0`.
    fn refusals(&self) -> Vec<(PlacementActionKind, String)> {
        let refused = self.plan().refused_actions.into_iter();
        let of_shard = refused.filter(|it| it.shard_id == "s0");
        of_shard.map(|it| (it.kind(), it.reason)).collect()
    }

    fn close_primary(&self) {
        let copy = closed(&copy_of("s0", ShardReplicaRole::Primary));
        report_replica(&self.plane, &self.a, copy, NOW);
    }

    fn close_replica(&self) {
        let copy = closed(&copy_of("s0", ShardReplicaRole::Replica));
        report_replica(&self.plane, &self.b, copy, NOW);
    }
}

fn join(plane: &DurableControlPlane, id: &str) -> NodeLease {
    register(plane, id, &format!("http://{id}"), id, 0)
}

fn owned((addr, replica): (&str, Option<&str>)) -> (String, Option<String>) {
    (addr.into(), replica.map(Into::into))
}

#[test]
fn a_closed_primary_stays_the_primary_and_the_plan_names_it() {
    let pair = Pair::new(ControlPolicy::default());
    pair.close_primary();
    assert_eq!(pair.routes(), [("http://a", Some("http://b"))].map(owned));
    assert_eq!(pair.queued(), []);
    let plan = pair.plan();
    let copy = plan.replicas.iter().find(|it| it.node_id == "a").unwrap();
    assert_eq!(copy.role(), ShardReplicaRole::Primary);
    assert_eq!((copy.ready, &*copy.closed, copy.rows), (false, REASON, 10));
    let [(kind, reason)] = &pair.refusals()[..] else {
        panic!("{:?}", pair.refusals());
    };
    assert_eq!(*kind, PlacementActionKind::PromoteReplica);
    for named in ["\"s0\"", "\"a\"", REASON] {
        assert!(reason.contains(named), "{reason}");
    }

    // The node has opened it.
    let copy = copy_of("s0", ShardReplicaRole::Primary);
    report_replica(&pair.plane, &pair.a, copy, NOW);
    let plan = pair.plan();
    assert!(plan
        .replicas
        .iter()
        .all(|it| it.ready && it.closed.is_empty()));
    assert_eq!(pair.refusals(), []);
}

/// One closed primary does not keep the other changes from the routes.
#[test]
fn routes_go_on_to_change_while_a_primary_is_closed() {
    let pair = Pair::new(ControlPolicy::default());
    pair.close_primary();
    pair.close_replica();
    assert_eq!(pair.routes(), [("http://a", None)].map(owned));
    let copy = copy_of("s0", ShardReplicaRole::Replica);
    report_replica(&pair.plane, &pair.b, copy, NOW);
    assert_eq!(pair.routes(), [("http://a", Some("http://b"))].map(owned));
}

/// The same holds while the node is being emptied. Once its lease has ended it
/// is a lost node, whose shards other copies take over.
#[test]
fn a_replica_takes_over_when_the_node_of_a_closed_primary_is_lost() {
    for is_draining in [false, true] {
        let pair = Pair::new(ControlPolicy::default());
        pair.close_primary();
        if is_draining {
            let request = DrainNodeRequest {
                collection: String::new(),
                node_id: "a".into(),
                lease_token: pair.a.lease_token,
            };
            pair.plane.drain(request, NOW).unwrap();
        }
        let primary = |now: u64| {
            let (plan, _) = pair.plane.reconcile(false, now).unwrap();
            let mut copies = plan.replicas.into_iter();
            let primary = copies.find(|it| it.role() == ShardReplicaRole::Primary);
            primary.unwrap().node_id
        };
        let lost = pair.a.expires_unix_ms;
        let b = register(&pair.plane, "b", "http://b", "b", lost - 1);
        let copy = copy_of("s0", ShardReplicaRole::Replica);
        report_replica(&pair.plane, &b, copy, lost - 1);
        assert_eq!(primary(lost - 1), "a", "{is_draining}");
        assert_eq!(primary(lost), "b", "{is_draining}");
        // It comes back, and its copy is still closed.
        let a = register(&pair.plane, "a", "http://a", "a", lost + 1);
        let copy = closed(&copy_of("s0", ShardReplicaRole::Primary));
        report_replica(&pair.plane, &a, copy, lost + 1);
        assert_eq!(primary(lost + 1), "b", "{is_draining}");
    }
}

/// Nothing is made of a closed primary: it cannot be read.
#[test]
fn nothing_is_planned_from_a_closed_primary() {
    type Case = (&'static str, ControlPolicy, PlacementActionKind);
    let cases: [Case; 2] = [
        (
            "split",
            ControlPolicy {
                split_rows: 5,
                ..Default::default()
            },
            PlacementActionKind::SplitShard,
        ),
        (
            "copy",
            ControlPolicy::default(),
            PlacementActionKind::CopyReplica,
        ),
    ];
    for (name, policy, kind) in cases {
        let plane = DurableControlPlane::in_memory(ControlPolicy {
            replication_factor: if name == "copy" { 2 } else { 1 },
            ..policy
        });
        let [a, _b] = ["a", "b"].map(|id| join(&plane, id));
        let copy = copy_of("s0", ShardReplicaRole::Primary);
        for state in [copy.clone(), closed(&copy)] {
            report_replica(&plane, &a, state, NOW);
        }
        let actions = |plane: &DurableControlPlane| {
            let (plan, _) = plane.reconcile(false, NOW).unwrap();
            let kinds = plan.actions.iter().map(|it| it.kind());
            kinds.collect::<Vec<_>>()
        };
        assert_eq!(actions(&plane), [], "{name}");
        report_replica(&plane, &a, copy, NOW);
        assert_eq!(actions(&plane), [kind], "{name}");
    }
}

/// Neighbours are merged when both are small and open.
#[test]
fn a_closed_primary_is_not_merged() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 1,
        merge_rows: 100,
        ..Default::default()
    });
    let a = join(&plane, "a");
    let half = u64::MAX / 2;
    let parts = [("s0", 0..=half), ("s1", half + 1..=u64::MAX)];
    let [left, right] =
        parts.map(|(shard, range)| replica_state(shard, ShardReplicaRole::Primary, 10, 1, range));
    let merges = || plane.reconcile(false, NOW).unwrap().0.actions.len();
    for state in [left, right.clone(), closed(&right)] {
        report_replica(&plane, &a, state, NOW);
    }
    assert_eq!(merges(), 0);
    report_replica(&plane, &a, right, NOW);
    assert_eq!(merges(), 1);
}

#[test]
fn a_closed_replica_is_not_routed_and_another_node_gets_a_copy() {
    let pair = Pair::new(ControlPolicy::default());
    pair.close_replica();
    assert_eq!(pair.routes(), [("http://a", None)].map(owned));
    // Not on its own node, where its files are.
    assert_eq!(pair.queued(), []);
    let [(kind, reason)] = &pair.refusals()[..] else {
        panic!("{:?}", pair.refusals());
    };
    assert_eq!(*kind, PlacementActionKind::CopyReplica);
    for named in ["\"s0\"", "\"b\"", REASON] {
        assert!(reason.contains(named), "{reason}");
    }
    join(&pair.plane, "c");
    let copy = (PlacementActionKind::CopyReplica, "c".to_string());
    assert_eq!(pair.queued(), [copy]);
    assert_eq!(pair.refusals(), []);
}

/// A node has begun a copy, and cannot open it after a restart.
#[test]
fn a_copy_that_is_closed_before_it_is_done_is_made_elsewhere() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        ..Default::default()
    });
    let [a, b] = ["a", "b"].map(|id| join(&plane, id));
    report_replica(&plane, &a, copy_of("s0", ShardReplicaRole::Primary), NOW);
    let targets = || {
        let (plan, _) = plane.reconcile(false, NOW).unwrap();
        let actions = plan.actions.into_iter();
        actions.map(|it| it.target_node_id).collect::<Vec<_>>()
    };
    assert_eq!(targets(), ["b"]);
    join(&plane, "c");
    let copy = closed(&copy_of("s0", ShardReplicaRole::Replica));
    report_replica(&plane, &b, copy, NOW);
    assert_eq!(targets(), ["c"]);
}

/// The node says that its configuration has the shard when the plane wants to make
/// a copy there. It would refuse that each time.
#[test]
fn a_node_that_is_configured_for_a_shard_gets_no_copy() {
    let pair = Pair::new(ControlPolicy::default());
    let on_b = |ready: bool| {
        let copy = ShardReplicaState {
            configured: true,
            ready,
            ..copy_of("s0", ShardReplicaRole::Replica)
        };
        report_replica(&pair.plane, &pair.b, copy, NOW);
        let copies = pair.plan().replicas;
        let is_named = |it: &ShardReplicaState| it.node_id == "b" && it.configured;
        assert!(copies.iter().any(is_named), "{copies:?}");
    };
    let to = |node_id: &str| [(PlacementActionKind::CopyReplica, node_id.to_string())];
    let emptied = DrainNodeRequest {
        collection: String::new(),
        node_id: "a".into(),
        lease_token: pair.a.lease_token,
    };
    pair.plane.drain(emptied, NOW).unwrap();
    assert_eq!(pair.queued(), to("b"));
    for ready in [true, false] {
        on_b(ready);
        assert_eq!(pair.queued(), []);
        let [(kind, reason)] = &pair.refusals()[..] else {
            panic!("{:?}", pair.refusals());
        };
        assert_eq!(*kind, PlacementActionKind::CopyReplica);
        for named in ["\"s0\"", "\"a\"", "\"b\" is in its configuration"] {
            assert!(reason.contains(named), "{reason}");
        }
    }
    join(&pair.plane, "c");
    assert_eq!(pair.queued(), to("c"));
    on_b(true);
    assert_eq!(pair.queued(), to("c"));
    assert_eq!(pair.refusals(), []);
}

/// The plan names no copy that stands in the way when a node is alone.
#[test]
fn a_primary_from_a_configuration_does_not_stand_in_its_own_way() {
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let a = join(&plane, "a");
    let copy = ShardReplicaState {
        configured: true,
        ..copy_of("s0", ShardReplicaRole::Primary)
    };
    report_replica(&plane, &a, copy, NOW);
    let plan = plane.reconcile(false, NOW).unwrap().0;
    assert_eq!(plan.refused_actions, []);
    join(&plane, "b");
    let plan = plane.reconcile(false, NOW).unwrap().0;
    assert_eq!(plan.actions[0].target_node_id, "b");
}

/// A shard has three copies, and that on `c` is to go. The others are no
/// reason to remove it while they are closed.
#[test]
fn a_removal_waits_while_the_other_copies_are_closed() {
    let pair = Pair::new(ControlPolicy::default());
    let c = join(&pair.plane, "c");
    report_replica(
        &pair.plane,
        &c,
        copy_of("s0", ShardReplicaRole::Replica),
        NOW,
    );
    super::needed_copies::queue_removal(&pair.plane, &c, "s0");
    let removal = [(PlacementActionKind::DropReplica, "c".to_string())];
    pair.close_replica();
    assert_eq!(pair.queued(), removal, "the primary is open");
    pair.close_primary();
    assert_eq!(pair.queued(), []);
    let copy = copy_of("s0", ShardReplicaRole::Replica);
    report_replica(&pair.plane, &pair.b, copy, NOW);
    assert_eq!(pair.queued(), removal, "b is open again");
}

#[test]
fn a_report_of_a_copy_in_two_states_is_refused() {
    let pair = Pair::new(ControlPolicy::default());
    let report = |replica: ShardReplicaState| {
        let request = ReportShardRequest {
            collection: String::new(),
            node_id: "a".into(),
            lease_token: pair.a.lease_token,
            number: next_number(),
            replica: Some(replica),
        };
        pair.plane.report(request, NOW)
    };
    let both = ShardReplicaState {
        ready: true,
        ..closed(&copy_of("s0", ShardReplicaRole::Primary))
    };
    let ready_and_removed = ShardReplicaState {
        removed: true,
        closed: String::new(),
        ..both.clone()
    };
    let closed_and_removed = ShardReplicaState {
        removed: true,
        ready: false,
        ..both.clone()
    };
    for copy in [both.clone(), ready_and_removed, closed_and_removed] {
        let error = report(copy).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains("more than one of"), "{error:?}");
    }
    let state = pair.plane.lock_state().unwrap();
    let error = DurableControlPlane::checked_output(&state, "a", both).unwrap_err();
    assert!(error.message().contains("no closed reason"), "{error:?}");
}

/// The report comes late: the plane has taken the copy off its record since. It
/// would stay there for good.
#[test]
fn a_report_of_a_closed_copy_that_the_plane_does_not_have_is_refused() {
    let pair = Pair::new(ControlPolicy::default());
    let c = join(&pair.plane, "c");
    let copy = closed(&copy_of("s0", ShardReplicaRole::Replica));
    let request = ReportShardRequest {
        collection: String::new(),
        node_id: "c".into(),
        lease_token: c.lease_token,
        number: next_number(),
        replica: Some(copy),
    };
    let error = pair.plane.report(request, NOW).unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    for named in ["\"s0\"", "\"c\""] {
        assert!(error.message().contains(named), "{error:?}");
    }
    assert_eq!(pair.plan().replicas.len(), 2);
}

/// The balance advice counts it, since it is scanned again once it is open, and
/// does not move it.
#[test]
fn a_closed_primary_is_not_advised_to_move() {
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let [a, b] = ["a", "b"].map(|id| join(&plane, id));
    for (node, rate) in [(&a, 10), (&b, 1_000)] {
        let (id, server) = (node.node_id.clone(), NodeResidency::Server);
        measured(&plane, node, &id, rate, NOW, server, NOW);
    }
    let copy = copy_of("s0", ShardReplicaRole::Primary);
    let advice = || {
        let any = |_: &str| BalancePool::default();
        let request = PlanBalanceRequest::default();
        let advice = plane.plan_balance(&request, 1, &any, NOW).unwrap();
        (advice.moves.len(), advice.seconds_before)
    };
    report_replica(&plane, &a, copy.clone(), NOW);
    assert_eq!(advice(), (1, 1.0));
    report_replica(&plane, &a, closed(&copy), NOW);
    assert_eq!(advice(), (0, 1.0));
}
