//! What was planned for a primary whose node is lost before it is done. Another
//! copy takes over and gets the writes from then on.

use super::*;
use crate::control_plane::state::{replica_key, ActionSpec};
use crate::pb::{ClusterPlan, PlacementAction};

const LATER: u64 = 9_000;
const EXPIRED: u64 = 10_500;

/// The primary of `s0` is on `a`, with a copy on `b`.
struct Cluster {
    plane: DurableControlPlane,
    a: NodeLease,
    b: NodeLease,
    c: NodeLease,
}

fn copy_of(shard: &str, role: ShardReplicaRole, rows: u64) -> ShardReplicaState {
    ShardReplicaState {
        slot_limit: Some(1 << 20),
        ..replica_state(shard, role, rows, 1, 0..=u64::MAX)
    }
}

fn drain(plane: &DurableControlPlane, node: &NodeLease) {
    let request = DrainNodeRequest {
        collection: String::new(),
        node_id: node.node_id.clone(),
        lease_token: node.lease_token,
    };
    plane.drain(request, 200).unwrap();
}

impl Cluster {
    fn new(policy: ControlPolicy) -> Self {
        let plane = DurableControlPlane::in_memory(policy);
        let [a, b] = ["a", "b"].map(|id| register(&plane, id, &format!("http://{id}"), id, 0));
        let [primary, replica] = [ShardReplicaRole::Primary, ShardReplicaRole::Replica];
        report_replica(&plane, &a, copy_of("s0", primary, 100), 100);
        report_replica(&plane, &b, copy_of("s0", replica, 100), 100);
        let c = register(&plane, "c", "http://c", "c", 100);
        Self { plane, a, b, c }
    }

    fn plan(&self, now: u64) -> ClusterPlan {
        self.plane.reconcile(false, now).unwrap().0
    }

    /// The only action of the plan.
    fn planned(&self, now: u64) -> PlacementAction {
        let [action] = &self.plan(now).actions[..] else {
            panic!("{:?}", self.plan(now).actions);
        };
        action.clone()
    }

    /// The lease of every node but `lost` goes on, and that one's ends.
    fn lose(&self, lost: &NodeLease) {
        for lease in [&self.a, &self.b, &self.c] {
            if lease.node_id != lost.node_id {
                let request = RenewNodeLeaseRequest {
                    collection: String::new(),
                    node_id: lease.node_id.clone(),
                    lease_token: lease.lease_token,
                    capacity: None,
                    lease_ms: 10_000,
                    grants_revision: 0,
                };
                self.plane.renew(request, LATER).unwrap();
            }
        }
        self.plan(EXPIRED);
    }

    /// `b` has taken over from `a`, and got 50 rows.
    fn b_takes_over(&self) {
        self.lose(&self.a);
        assert_eq!(self.primary(EXPIRED), ("b".into(), 100));
        let grown = copy_of("s0", ShardReplicaRole::Primary, 150);
        report_replica(&self.plane, &self.b, grown, EXPIRED);
    }

    /// The node of the primary, and its rows.
    fn primary(&self, now: u64) -> (String, u64) {
        let replicas = self.plan(now).replicas.into_iter();
        let is_it = |one: &ShardReplicaState| {
            one.shard_id == "s0" && one.role() == ShardReplicaRole::Primary
        };
        let primaries: Vec<_> = replicas.filter(is_it).collect();
        let [primary] = &primaries[..] else {
            panic!("{primaries:?}");
        };
        (primary.node_id.clone(), primary.rows)
    }
}

/// `b` has started again when `a` is lost, maybe with another disk. The plane goes by
/// what its node says of the copy since, and not by what it said before.
#[test]
fn a_copy_takes_over_once_its_node_has_reported_it_since_its_start() {
    for lost_files in ["", "its files are not here"] {
        let cluster = Cluster::new(ControlPolicy {
            replication_factor: 2,
            ..Default::default()
        });
        let b = register(&cluster.plane, "b", "http://b", "b", 200);
        let cluster = Cluster { b, ..cluster };
        cluster.lose(&cluster.a);
        assert_eq!(cluster.primary(EXPIRED).0, "a");
        let copy = ShardReplicaState {
            ready: lost_files.is_empty(),
            closed: lost_files.into(),
            ..copy_of("s0", ShardReplicaRole::Replica, 100)
        };
        report_replica(&cluster.plane, &cluster.b, copy, EXPIRED);
        let leads = if lost_files.is_empty() { "b" } else { "a" };
        assert_eq!(cluster.primary(EXPIRED).0, leads, "{lost_files:?}");
    }
}

/// `c` has all that `a` had, and reaches the plane after `b` has taken over.
#[test]
fn a_copy_of_a_lost_primary_does_not_take_over() {
    let cluster = Cluster::new(ControlPolicy {
        replication_factor: 3,
        ..Default::default()
    });
    let copy = cluster.planned(200);
    assert_eq!((&*copy.source_node_id, &*copy.target_node_id), ("a", "c"));
    cluster.b_takes_over();
    let copied = copy_of("s0", ShardReplicaRole::Replica, 100);
    let (c, id) = (&cluster.c, copy.action_id);
    complete(&cluster.plane, c, id, vec![copied], EXPIRED).unwrap_err();
    assert_eq!(cluster.primary(EXPIRED), ("b".into(), 150));

    // It is to have what `b` has.
    let copy = cluster.planned(EXPIRED);
    assert_eq!((&*copy.source_node_id, &*copy.target_node_id), ("b", "c"));
    let copied = copy_of("s0", ShardReplicaRole::Replica, 150);
    complete(&cluster.plane, c, copy.action_id, vec![copied], EXPIRED).unwrap();
    assert_eq!(cluster.primary(EXPIRED), ("b".into(), 150));
}

/// `a` is back with the rows that it had. It does not get what `b` takes, so a search
/// that `b` does not answer must not go there and miss them. A copy of `b` is asked.
#[test]
fn a_former_primary_does_not_answer_for_the_new_one() {
    let cluster = Cluster::new(ControlPolicy {
        replication_factor: 3,
        ..Default::default()
    });
    let route = || {
        let routes = cluster.plan(EXPIRED).topology.into_iter();
        let routes: Vec<_> = routes.map(|it| (it.addr, it.replica)).collect();
        routes
    };
    let to = |primary: &str, replica: &str| vec![(primary.to_string(), replica.to_string())];
    let first = cluster.plan(200).topology;
    assert_eq!(
        (&*first[0].addr, &*first[0].replica),
        ("http://a", "http://b")
    );
    cluster.b_takes_over();
    assert_eq!(route(), to("http://b", ""));
    let a = register(&cluster.plane, "a", "http://a", "a", EXPIRED);
    for _ in 0..2 {
        let old = copy_of("s0", ShardReplicaRole::Replica, 100);
        report_replica(&cluster.plane, &a, old, EXPIRED);
        assert_eq!(route(), to("http://b", ""));
    }

    // Three copies are wanted and `b` has the only one in its log: `c` gets one, and so
    // does `a`, whose image replaces its old copy.
    let actions = cluster.plan(EXPIRED).actions;
    let copies: Vec<_> = actions
        .iter()
        .map(|it| (it.kind(), &*it.target_node_id))
        .collect();
    let copy = PlacementActionKind::CopyReplica;
    assert_eq!(copies, [(copy, "c"), (copy, "a")]);
    let copied = vec![copy_of("s0", ShardReplicaRole::Replica, 150)];
    let id = actions[0].action_id;
    complete(&cluster.plane, &cluster.c, id, copied, EXPIRED).unwrap();
    assert_eq!(route(), to("http://b", "http://c"));
}

/// Two nodes were to have a copy of `a`, which is being emptied. The first one
/// that completes it takes over at once, before the plane plans again.
#[test]
fn a_second_copy_of_an_emptied_primary_does_not_take_over() {
    let cluster = Cluster::new(ControlPolicy {
        replication_factor: 1,
        ..Default::default()
    });
    let Cluster { plane, a, b, c } = &cluster;
    drain(plane, a);
    let mut state = plane.lock_state().unwrap();
    state.replicas.retain(|_, held| held.node_id == "a");
    let held = state.replicas[&replica_key("s0", "a")].clone();
    let [first, second] = [b, c].map(|target| {
        let copy = ActionSpec {
            kind: PlacementActionKind::CopyReplica,
            peer_shard_id: String::new(),
            peer_source_generation: 0,
            target_node_id: target.node_id.clone(),
            target_generation: held.generation,
            reason: "graceful drain",
            child_slot_ranges: Vec::new(),
        };
        DurableControlPlane::push_action(&mut state, &held, copy).unwrap();
        state.actions.last().unwrap().action_id
    });
    drop(state);
    let copied = || vec![copy_of("s0", ShardReplicaRole::Replica, 100)];
    stops_writes(plane, "a", first);
    complete(plane, b, first, copied(), 200).unwrap();
    stops_writes(plane, "a", second);
    complete(plane, c, second, copied(), 200).unwrap_err();
    assert_eq!(cluster.primary(200), ("b".into(), 100));
}

/// The generation of the primary can change while a copy is queued.
#[test]
fn a_copy_is_planned_again_for_the_next_generation() {
    let cluster = Cluster::new(ControlPolicy {
        replication_factor: 3,
        ..Default::default()
    });
    assert_eq!(cluster.planned(200).source_generation, 7);
    for (lease, role) in [
        (&cluster.a, ShardReplicaRole::Primary),
        (&cluster.b, ShardReplicaRole::Replica),
    ] {
        let next = ShardReplicaState {
            generation: 8,
            ..copy_of("s0", role, 100)
        };
        report_replica(&cluster.plane, lease, next, 200);
    }
    let copy = cluster.planned(200);
    assert_eq!((copy.source_generation, copy.target_generation), (8, 8));
}

/// `a` has split or compacted the shard, and is back with the result.
#[test]
fn a_rewrite_by_a_lost_primary_does_not_replace_the_new_one() {
    let policies = [
        ControlPolicy {
            split_rows: 99,
            ..Default::default()
        },
        ControlPolicy {
            compact_segments: 1,
            ..Default::default()
        },
    ];
    for policy in policies {
        let cluster = Cluster::new(ControlPolicy {
            replication_factor: 2,
            ..policy
        });
        let rewrite = cluster.planned(200);
        assert_eq!(rewrite.target_node_id, "a");
        cluster.b_takes_over();
        let a = register(&cluster.plane, "a", "http://a", "a", EXPIRED);
        let generation = rewrite.target_generation;
        let outputs = match rewrite.kind() {
            PlacementActionKind::CompactShard => vec![ShardReplicaState {
                slot_limit: Some(1 << 20),
                ..action_output("s0", generation, 0, u64::MAX, 100)
            }],
            _ => {
                let middle = u64::MAX / 2;
                let halves = [("s1", 0, middle), ("s2", middle + 1, u64::MAX)];
                let ranges = halves.into_iter().zip(&rewrite.child_slot_ranges);
                let child =
                    |((id, lo, hi), ids): ((_, _, _), &crate::pb::SlotRange)| ShardReplicaState {
                        slot_offset: ids.slot_offset,
                        slot_limit: Some(ids.slot_limit),
                        ..action_output(id, generation, lo, hi, 50)
                    };
                ranges.map(child).collect()
            }
        };
        complete(&cluster.plane, &a, rewrite.action_id, outputs, EXPIRED).unwrap_err();
        assert_eq!(cluster.primary(EXPIRED), ("b".into(), 150));
        // The copy on `a` does not follow `b`, so a copy of `b` is made first.
        let actions = cluster.plan(EXPIRED).actions.into_iter();
        let mut copies = actions.filter(|it| it.kind() == PlacementActionKind::CopyReplica);
        let copy = copies.next().unwrap();
        assert_eq!((copy.source_node_id.as_str(), copies.next()), ("b", None));
        let target = if copy.target_node_id == "a" {
            &a
        } else {
            &cluster.c
        };
        let copied = vec![copy_of("s0", ShardReplicaRole::Replica, 150)];
        complete(&cluster.plane, target, copy.action_id, copied, EXPIRED).unwrap();
        // `b` does it now.
        let actions = cluster.plan(EXPIRED).actions;
        let mut of_kind = actions.iter().filter(|it| it.kind == rewrite.kind);
        assert_eq!(of_kind.next().map(|it| &*it.target_node_id), Some("b"));
        assert_eq!(of_kind.next(), None);
    }
}

/// `c` was to copy the shard, and is lost.
#[test]
fn a_shard_splits_although_a_node_that_was_to_copy_it_is_lost() {
    let cluster = Cluster::new(ControlPolicy {
        replication_factor: 3,
        split_rows: 99,
        ..Default::default()
    });
    assert_eq!(cluster.planned(200).target_node_id, "c");
    cluster.lose(&cluster.c);
    let actions = cluster.plan(EXPIRED).actions;
    let is_split = |it: &PlacementAction| it.kind() == PlacementActionKind::SplitShard;
    assert!(actions.iter().any(is_split), "{actions:?}");
}

/// `c` was to take the shard off `a`, whose disk is nearly full, and is lost.
/// The disk of `b` is half full, and it has a copy.
#[test]
fn a_full_node_is_relieved_although_the_node_that_was_to_do_it_is_lost() {
    let cluster = Cluster::new(ControlPolicy {
        replication_factor: 1,
        ..Default::default()
    });
    for (lease, used_disk_bytes) in [(&cluster.a, 900), (&cluster.b, 500)] {
        let request = RenewNodeLeaseRequest {
            collection: String::new(),
            node_id: lease.node_id.clone(),
            lease_token: lease.lease_token,
            capacity: Some(NodeCapacity {
                disk_bytes: 1_000,
                used_disk_bytes,
                failure_domain: lease.node_id.clone(),
                ..Default::default()
            }),
            lease_ms: 10_000,
            grants_revision: 0,
        };
        cluster.plane.renew(request, 200).unwrap();
    }
    assert_eq!(cluster.planned(200).target_node_id, "c");
    cluster.lose(&cluster.c);
    register(&cluster.plane, "d", "http://d", "d", EXPIRED);
    let actions = cluster.plan(EXPIRED).actions;
    let targets: Vec<_> = actions.iter().map(|it| &*it.target_node_id).collect();
    assert_eq!(targets, ["c", "d"]);
}
