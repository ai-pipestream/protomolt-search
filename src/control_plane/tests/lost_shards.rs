//! What the routes of a cluster do while no copy of one shard can be reached.

use super::*;

/// The end of the first half of the hash space.
const HALF: u64 = u64::MAX / 2;
/// Longer than a lease.
const LONG: u64 = 10_000;

/// Two shards, `left` and `right`, whose primaries are on `a`. `left` has a
/// copy on `b`.
struct Cluster {
    plane: DurableControlPlane,
    a: NodeLease,
    b: NodeLease,
}

/// A copy with a listener of its own, as each shard of a node has.
fn copy_on(node: &NodeLease, shard: &str, role: ShardReplicaRole) -> ShardReplicaState {
    let (range, slot_offset) = match shard {
        "left" => (0..=HALF, 0),
        _ => (HALF + 1..=u64::MAX, 1 << 20),
    };
    ShardReplicaState {
        addr: addr(&node.node_id, shard),
        slot_offset,
        slot_limit: Some(slot_offset + (1 << 20)),
        ..replica_state(shard, role, 10, 1, range)
    }
}

fn addr(node_id: &str, shard: &str) -> String {
    format!("http://{node_id}-{shard}")
}

fn join(plane: &DurableControlPlane, node_id: &str, now: u64) -> NodeLease {
    register(plane, node_id, &format!("http://{node_id}"), node_id, now)
}

impl Cluster {
    fn new() -> Self {
        let plane = DurableControlPlane::in_memory(ControlPolicy {
            replication_factor: 1,
            ..Default::default()
        });
        let [a, b] = ["a", "b"].map(|id| join(&plane, id, 0));
        let cluster = Self { plane, a, b };
        cluster.report(&cluster.a, "left", ShardReplicaRole::Primary, 0);
        cluster.report(&cluster.b, "left", ShardReplicaRole::Replica, 0);
        assert_eq!(cluster.routes(0), [], "the right half is not there yet");
        cluster.report(&cluster.a, "right", ShardReplicaRole::Primary, 0);
        assert_eq!(
            cluster.routes(0),
            [route(("a", "left"), "b"), route(("a", "right"), "")]
        );
        cluster
    }

    fn report(&self, node: &NodeLease, shard: &str, role: ShardReplicaRole, now: u64) {
        report_replica(&self.plane, node, copy_on(node, shard, role), now);
    }

    /// The published primary and replica of each shard.
    fn routes(&self, now: u64) -> Vec<(String, String)> {
        let (plan, _) = self.plane.reconcile(false, now).unwrap();
        let routes = plan.topology.into_iter();
        routes.map(|route| (route.addr, route.replica)).collect()
    }

    /// The lease of `a` ends, and `b` renews its own.
    fn lose_a(&self) {
        let renewal = RenewNodeLeaseRequest {
            node_id: self.b.node_id.clone(),
            lease_token: self.b.lease_token,
            lease_ms: LONG,
            ..Default::default()
        };
        self.plane.renew(renewal, LONG - 1).unwrap();
    }
}

/// The route to `shard` on `node_id`, with the copy of `left` on `replica`.
fn route((node_id, shard): (&str, &str), replica: &str) -> (String, String) {
    let replica = match replica {
        "" => String::new(),
        node_id => addr(node_id, shard),
    };
    (addr(node_id, shard), replica)
}

/// `right` is lost with `a`. `left` has another primary, which gets its writes.
#[test]
fn a_new_primary_is_routed_to_while_another_shard_is_lost() {
    let cluster = Cluster::new();
    cluster.lose_a();
    let lost = route(("a", "right"), "");
    assert_eq!(
        cluster.routes(LONG),
        [route(("b", "left"), ""), lost.clone()]
    );

    // `c` gets a copy of it, and `right` is back with its rows.
    let c = join(&cluster.plane, "c", LONG);
    cluster.report(&c, "left", ShardReplicaRole::Replica, LONG);
    assert_eq!(cluster.routes(LONG), [route(("b", "left"), "c"), lost]);
    let a = join(&cluster.plane, "a", LONG);
    cluster.report(&a, "right", ShardReplicaRole::Primary, LONG);
    // The copy of `left` there does not have what `b` has taken since.
    let both = [route(("b", "left"), "c"), route(("a", "right"), "")];
    assert_eq!(cluster.routes(LONG), both);
}

/// Neither a search nor a write goes to a copy that says it has a fault, or
/// that has another generation of the shard than its primary.
#[test]
fn a_replica_that_cannot_stand_in_for_its_primary_is_not_routed_to() {
    for (ready, generation) in [(false, 7), (true, 6)] {
        let cluster = Cluster::new();
        let copy = ShardReplicaState {
            ready,
            generation,
            ..copy_on(&cluster.b, "left", ShardReplicaRole::Replica)
        };
        report_replica(&cluster.plane, &cluster.b, copy, 1);
        let routes = [route(("a", "left"), ""), route(("a", "right"), "")];
        assert_eq!(cluster.routes(1), routes, "{ready} {generation}");
    }
}

/// Its node is there, and the only copy has a fault.
#[test]
fn a_shard_whose_only_copy_is_not_ready_keeps_its_route() {
    let cluster = Cluster::new();
    let broken = ShardReplicaState {
        ready: false,
        ..copy_on(&cluster.a, "right", ShardReplicaRole::Primary)
    };
    report_replica(&cluster.plane, &cluster.a, broken, 1);
    let c = join(&cluster.plane, "c", 1);
    let gone = ShardReplicaState {
        ready: false,
        ..copy_on(&cluster.a, "left", ShardReplicaRole::Primary)
    };
    report_replica(&cluster.plane, &cluster.a, gone, 1);
    cluster.report(&c, "left", ShardReplicaRole::Replica, 1);
    let [left, right] = &cluster.routes(1)[..] else {
        panic!("two shards");
    };
    assert_ne!(left.0, addr("a", "left"));
    assert_eq!(*right, route(("a", "right"), ""));
}

/// Both are lost: the plane cannot say anything better than what it has.
#[test]
fn the_routes_stay_when_every_node_is_lost() {
    let cluster = Cluster::new();
    let before = cluster.routes(0);
    assert_eq!(cluster.routes(2 * LONG), before);
    let (plan, _) = cluster.plane.reconcile(false, 2 * LONG).unwrap();
    assert_eq!(plan.topology_generation, 1);
}

/// Other nodes serve the rows of the lost shard under other names.
#[test]
fn shards_that_cover_the_range_of_a_lost_one_replace_it() {
    let cluster = Cluster::new();
    cluster.lose_a();
    for (name, range, slots) in [
        ("first", HALF + 1..=HALF + 9, 2 << 20),
        ("second", HALF + 10..=u64::MAX, 3 << 20),
    ] {
        let copy = ShardReplicaState {
            addr: addr("b", name),
            slot_offset: slots,
            slot_limit: Some(slots + (1 << 20)),
            ..replica_state(name, ShardReplicaRole::Primary, 10, 1, range)
        };
        report_replica(&cluster.plane, &cluster.b, copy, LONG);
    }
    let routes = ["left", "first", "second"].map(|shard| route(("b", shard), ""));
    assert_eq!(cluster.routes(LONG), routes);
}

/// Another shard has an address of the lost one now. The coordinator would
/// refuse a map that has it twice.
#[test]
fn the_routes_stay_while_another_shard_has_an_address_of_a_lost_one() {
    let left_at = |cluster: &Cluster, node: &NodeLease, addr: String| {
        let moved = ShardReplicaState {
            addr,
            ..copy_on(node, "left", ShardReplicaRole::Replica)
        };
        report_replica(&cluster.plane, node, moved, LONG);
    };
    // The new primary has the address of the old one of `right`.
    let cluster = Cluster::new();
    let before = cluster.routes(0);
    cluster.lose_a();
    left_at(&cluster, &cluster.b, addr("a", "right"));
    assert_eq!(cluster.routes(LONG), before);

    // The copy that the new primary gets has it.
    let cluster = Cluster::new();
    cluster.lose_a();
    let before = cluster.routes(LONG);
    assert_eq!(before[0], route(("b", "left"), ""));
    let c = join(&cluster.plane, "c", LONG);
    left_at(&cluster, &c, addr("a", "right"));
    assert_eq!(cluster.routes(LONG), before);

    // It has the address of the copy of `right`, which is lost as well.
    let cluster = Cluster::new();
    let c = join(&cluster.plane, "c", 0);
    cluster.report(&c, "right", ShardReplicaRole::Replica, 0);
    let before = cluster.routes(0);
    assert_eq!(before[1], route(("a", "right"), "c"));
    cluster.lose_a();
    left_at(&cluster, &cluster.b, addr("c", "right"));
    assert_eq!(cluster.routes(LONG), before);
}

/// A node that is to be emptied finishes a split that it had begun. Its halves
/// are there, and nowhere else yet, so they are routed to.
#[test]
fn the_halves_of_a_split_on_a_node_that_is_emptied_are_routed_to() {
    let policy = ControlPolicy {
        replication_factor: 1,
        split_rows: 100,
        ..Default::default()
    };
    let plane = DurableControlPlane::in_memory(policy);
    let a = join(&plane, "a", 0);
    let whole = ShardReplicaState {
        addr: addr("a", "whole"),
        slot_limit: Some(4 << 20),
        ..replica_state("whole", ShardReplicaRole::Primary, 101, 1, 0..=u64::MAX)
    };
    report_replica(&plane, &a, whole, 0);
    let (plan, _) = plane.reconcile(false, 0).unwrap();
    let kind = PlacementActionKind::SplitShard as i32;
    let split = plan.actions.iter().find(|one| one.kind == kind).unwrap();
    let request = DrainNodeRequest {
        collection: String::new(),
        node_id: a.node_id.clone(),
        lease_token: a.lease_token,
    };
    plane.drain(request, 1).unwrap();
    let ranges = [(0, HALF, 51), (HALF + 1, u64::MAX, 50)];
    let names = ["left", "right"].into_iter().zip(ranges);
    let halves = names.zip(&split.child_slot_ranges);
    let halves = halves.map(|((name, (lo, hi, rows)), slots)| ShardReplicaState {
        addr: addr("a", name),
        slot_offset: slots.slot_offset,
        slot_limit: Some(slots.slot_limit),
        ..action_output(name, split.target_generation, lo, hi, rows)
    });
    complete(&plane, &a, split.action_id, halves.collect(), 1).unwrap();
    let (plan, _) = plane.reconcile(false, 1).unwrap();
    let routes: Vec<_> = plan.topology.iter().map(|route| &route.addr).collect();
    assert_eq!(routes, ["http://a-left", "http://a-right"]);
}

/// A plane that lost its state meets copies that nodes placed: each reports
/// as a replica, and the plane has no primary record of either shard. It
/// promotes neither, publishes no route, and names each shard that waits in the
/// plan, with ForcePromoteReplica as the way on.
#[test]
fn a_new_plane_names_every_placed_shard_it_cannot_give_a_primary() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 1,
        ..Default::default()
    });
    let a = join(&plane, "a", 0);
    for shard in ["left", "right"] {
        report_replica(&plane, &a, copy_on(&a, shard, ShardReplicaRole::Replica), 0);
    }
    let (plan, _) = plane.reconcile(false, 0).unwrap();
    assert_eq!(plan.topology, []);
    let mut waiting: Vec<(String, String)> = plan
        .refused_actions
        .into_iter()
        .filter(|refused| refused.kind() == PlacementActionKind::PromoteReplica)
        .map(|refused| (refused.shard_id, refused.reason))
        .collect();
    waiting.sort();
    let expected = ["left", "right"].map(|shard| {
        let reason = format!(
            "shard {shard:?} has no primary record, so no replica can be shown to hold the \
             writes a primary acknowledged; force one with ForcePromoteReplica"
        );
        (shard.to_string(), reason)
    });
    assert_eq!(waiting, expected);
}
