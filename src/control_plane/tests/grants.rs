//! Which node may take the writes of a shard, and when another one gets them.

use super::*;
use crate::control_plane::clock::time_of_day_ms;
use crate::pb::{ForcePromoteReplicaRequest, WriteGrant};

const NOW: u64 = 100;
const LEASE: u64 = 10_000;

fn policy() -> ControlPolicy {
    ControlPolicy {
        replication_factor: 2,
        split_rows: u64::MAX,
        ..Default::default()
    }
}

/// Nodes `a` and `b`, and the primary of `s0` on `a`.
struct Pair {
    plane: DurableControlPlane,
    a: NodeLease,
    b: NodeLease,
}

impl Pair {
    fn new() -> Self {
        Self::of(DurableControlPlane::in_memory(policy()))
    }

    fn of(plane: DurableControlPlane) -> Self {
        let [a, b] = ["a", "b"].map(|id| register(&plane, id, &format!("http://{id}"), id, NOW));
        report(&plane, &a, "s0", ShardReplicaRole::Primary, 10, 1, NOW);
        Self { plane, a, b }
    }

    /// `b` has a copy, too.
    fn of_two() -> Self {
        let it = Self::new();
        it.b_has_a_copy(NOW);
        it
    }

    fn b_has_a_copy(&self, now: u64) {
        let role = ShardReplicaRole::Replica;
        report(&self.plane, &self.b, "s0", role, 10, 1, now);
    }

    fn renewed_for(&self, held: &NodeLease, heard: u64, lease_ms: u64, now: u64) -> NodeLease {
        let request = RenewNodeLeaseRequest {
            node_id: held.node_id.clone(),
            lease_token: held.lease_token,
            lease_ms,
            grants_revision: heard,
            ..Default::default()
        };
        self.plane.renew(request, now).unwrap()
    }

    /// The node goes by `held` and asks for the next one.
    fn renewed(&self, held: &NodeLease, now: u64) -> NodeLease {
        self.renewed_for(held, held.control_revision, LEASE, now)
    }

    /// The node registers because its lease has ended, and says that it goes by it.
    fn registered(&self, held: &NodeLease, now: u64) -> NodeLease {
        let request = RegisterNodeRequest {
            node_id: held.node_id.clone(),
            addr: format!("http://{}", held.node_id),
            lease_ms: LEASE,
            grants_revision: held.control_revision,
            ..Default::default()
        };
        self.plane.register(request, now).unwrap()
    }

    /// Which node has the primary copy when the plane goes over its record.
    fn primary(&self, now: u64) -> String {
        let (plan, _) = self.plane.reconcile(false, now).unwrap();
        let mut copies = plan.replicas.into_iter();
        let primary = copies.find(|copy| copy.role() == ShardReplicaRole::Primary);
        primary.unwrap().node_id
    }

    /// An operator has the copy on `b` take over, whatever it lacks.
    fn force_b(&self, now: u64) -> Result<(), tonic::Status> {
        let request = ForcePromoteReplicaRequest {
            shard_id: "s0".into(),
            node_id: "b".into(),
            accept_record_loss: true,
            ..Default::default()
        };
        self.plane.force_promote(request, now)
    }

    /// Why no other copy takes over.
    fn refusal(&self) -> String {
        let refused = self.plane.plan().unwrap().refused_actions;
        let mut refused = refused.into_iter();
        let promotion = refused.find(|it| it.kind() == PlacementActionKind::PromoteReplica);
        promotion.map(|it| it.reason).unwrap_or_default()
    }
}

fn granted(lease: &NodeLease) -> Vec<(&str, bool)> {
    let grants = lease.write_grants.iter();
    let grants = grants.map(|it: &WriteGrant| (&*it.shard_id, it.outlasts_lease));
    grants.collect()
}

#[test]
fn only_the_node_with_the_primary_copy_takes_writes() {
    let pair = Pair::of_two();
    assert_eq!(granted(&pair.renewed(&pair.a, NOW)), [("s0", false)]);
    assert_eq!(granted(&pair.renewed(&pair.b, NOW)), []);
}

/// It cannot take a write. A right that outlasts the lease would keep every other
/// copy from taking over once the node is lost.
#[test]
fn a_copy_that_is_closed_or_gone_gets_no_right() {
    for (closed, removed) in [("a damaged file", false), ("", true)] {
        let pair = Pair::new();
        let copy = ShardReplicaState {
            ready: false,
            closed: closed.into(),
            removed,
            ..replica_state("s0", ShardReplicaRole::Primary, 10, 1, 0..=u64::MAX)
        };
        report_replica(&pair.plane, &pair.a, copy, NOW);
        assert_eq!(granted(&pair.renewed(&pair.a, NOW)), [], "{closed:?}");
    }
}

/// Nobody could take over from it, so it goes on while the plane is away. That ends
/// as soon as another copy is to be made.
#[test]
fn the_right_to_an_only_copy_outlasts_the_lease() {
    let pair = Pair::new();
    let alone = pair.renewed(&pair.a, NOW);
    assert_eq!(granted(&alone), [("s0", true)]);
    pair.plane.reconcile(false, NOW).unwrap();
    let copies = pair.plane.plan().unwrap().actions;
    assert_eq!(copies[0].kind(), PlacementActionKind::CopyReplica);
    assert_eq!(granted(&pair.renewed(&alone, NOW)), [("s0", false)]);
}

/// Files that are lost for good cannot take over.
#[test]
fn a_copy_is_the_only_one_beside_one_that_is_gone() {
    let pair = Pair::of_two();
    let gone = ShardReplicaState {
        ready: false,
        removed: true,
        ..replica_state("s0", ShardReplicaRole::Replica, 10, 1, 0..=u64::MAX)
    };
    report_replica(&pair.plane, &pair.b, gone, NOW);
    assert_eq!(granted(&pair.renewed(&pair.a, NOW)), [("s0", true)]);
}

/// The copy that is made meanwhile lacks what `a` takes. `a` has to hear of it
/// first, and to say so.
#[test]
fn no_copy_takes_over_that_the_old_node_does_not_know_of() {
    let pair = Pair::new();
    let alone = pair.renewed(&pair.a, NOW);
    pair.b_has_a_copy(NOW);
    let ended = NOW + LEASE;
    pair.renewed(&pair.b, NOW + LEASE / 2);
    assert_eq!(pair.primary(ended), "a");
    let why = pair.refusal();
    assert!(
        why.contains("\"a\"") && why.contains("has to come back first"),
        "{why}"
    );

    // It is back and hears that it is no longer alone. The answer can be lost, so
    // the plane does not count on it yet.
    let back = pair.registered(&alone, ended);
    assert_eq!(granted(&back), [("s0", false)]);
    report(
        &pair.plane,
        &back,
        "s0",
        ShardReplicaRole::Primary,
        10,
        1,
        ended,
    );
    pair.renewed(&pair.b, ended);
    pair.renewed(&pair.b, ended + LEASE / 2);
    assert_eq!(pair.primary(ended + LEASE), "a");
    let last = pair.registered(&back, ended + LEASE);
    pair.renewed(&pair.b, ended + LEASE);
    pair.renewed(&pair.b, ended + LEASE + LEASE / 2);
    assert_eq!(pair.primary(last.expires_unix_ms), "b");
    assert_eq!(pair.refusal(), "");
}

/// A machine that is gone for good cannot come back. A new one with its id goes by
/// no lease, and says that the copy is lost.
#[test]
fn a_copy_takes_over_once_that_of_the_old_node_is_given_up() {
    let pair = Pair::new();
    pair.renewed(&pair.a, NOW);
    pair.b_has_a_copy(NOW);
    let ended = NOW + LEASE;
    pair.renewed(&pair.b, NOW + LEASE / 2);
    assert_eq!(pair.primary(ended), "a");
    let anew = register(&pair.plane, "a", "http://a", "a", ended);
    let given_up = ShardReplicaState {
        ready: false,
        removed: true,
        ..replica_state("s0", ShardReplicaRole::Primary, 10, 1, 0..=u64::MAX)
    };
    report_replica(&pair.plane, &anew, given_up, ended);
    assert_eq!(pair.primary(ended), "b");
}

/// Nor does anybody have to wait for that: the operator says that the node is gone, and
/// what only it had.
#[test]
fn a_copy_is_forced_in_for_a_node_that_had_the_only_one_and_is_gone() {
    let pair = Pair::new();
    pair.renewed(&pair.a, NOW);
    pair.b_has_a_copy(NOW);
    pair.renewed(&pair.b, NOW + LEASE / 2);
    let refused = pair.force_b(NOW + LEASE - 1).unwrap_err();
    assert!(refused.message().contains("holds a lease"), "{refused}");
    let ended = NOW + LEASE;
    assert_eq!(pair.primary(ended), "a");
    let why = pair.refusal();
    assert!(why.contains("ForcePromoteReplica"), "{why}");
    pair.force_b(ended).unwrap();
    assert_eq!(
        (pair.primary(ended).as_str(), pair.refusal().as_str()),
        ("b", "")
    );
}

/// `a` is there, but its copy broke. It can take a write for as long as it has not
/// heard that it is not to.
#[test]
fn a_copy_waits_for_a_primary_that_is_not_ready_to_hear_of_it() {
    let pair = Pair::of_two();
    let held = pair.renewed(&pair.a, NOW);
    let broken = ShardReplicaState {
        ready: false,
        ..replica_state("s0", ShardReplicaRole::Primary, 10, 1, 0..=u64::MAX)
    };
    report_replica(&pair.plane, &held, broken, NOW);
    assert_eq!(pair.primary(NOW), "a");
    let why = pair.refusal();
    assert!(why.contains("has not heard yet"), "{why}");
    let next = pair.renewed(&held, NOW + 1);
    assert_eq!(granted(&next), []);
    // The answer with that can be lost.
    assert_eq!(pair.primary(NOW + 1), "a");
    pair.renewed(&next, NOW + 2);
    assert_eq!(pair.primary(NOW + 2), "b");
    let taken = pair.renewed(&pair.b, NOW + 2);
    assert_eq!(granted(&taken), [("s0", false)]);
}

/// The operator gives up the rows that `b` lacks by then. Those that `a` would still
/// take are no part of that.
#[test]
fn no_copy_is_forced_in_while_the_other_node_takes_writes() {
    for closed in ["", "a damaged file"] {
        let pair = Pair::new();
        let role = ShardReplicaRole::Replica;
        report(&pair.plane, &pair.b, "s0", role, 9, 1, NOW);
        let held = pair.renewed(&pair.a, NOW);
        let broken = ShardReplicaState {
            ready: false,
            closed: closed.into(),
            ..replica_state("s0", ShardReplicaRole::Primary, 10, 1, 0..=u64::MAX)
        };
        report_replica(&pair.plane, &held, broken, NOW);
        let refused = pair.force_b(NOW).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        assert!(
            refused.message().contains("can still take writes"),
            "{refused}"
        );
        assert_eq!(pair.primary(NOW), "a");

        // A node takes no writes for a copy that is closed, once it has heard that.
        let next = pair.renewed(&held, NOW + 1);
        pair.renewed(&next, NOW + 2);
        assert_eq!(pair.force_b(NOW + 2).is_ok(), !closed.is_empty());
        if closed.is_empty() {
            pair.renewed(&pair.b, NOW + LEASE / 2);
            let ended = NOW + 2 + LEASE;
            assert_eq!(pair.primary(ended), "a");
            pair.force_b(ended).unwrap();
        }
        assert_eq!(pair.primary(NOW + 2 + LEASE), "b");
    }
}

/// The answers to its renewals do not reach the node, which goes on with the first
/// one that it got.
#[test]
fn a_right_that_the_node_can_still_have_counts_until_it_says_otherwise() {
    let pair = Pair::new();
    let alone = pair.renewed(&pair.a, NOW);
    pair.b_has_a_copy(NOW);
    for unheard in 1..4 {
        let next = pair.renewed(&alone, NOW + unheard);
        assert_eq!(granted(&next), [("s0", false)]);
    }
    pair.renewed(&pair.b, NOW + LEASE / 2);
    let later = NOW + LEASE + 3;
    assert_eq!(pair.primary(later), "a");
    assert!(pair.refusal().contains("has to come back first"));
}

/// Until the node has the answer it goes by the longer one before.
#[test]
fn a_shorter_lease_does_not_end_the_one_before() {
    let pair = Pair::of_two();
    let long = pair.renewed(&pair.a, NOW);
    let short = pair.renewed_for(&long, long.control_revision, 1_000, NOW + 1);
    assert_eq!(short.expires_unix_ms, long.expires_unix_ms);
    pair.renewed(&pair.b, NOW + LEASE / 2);
    assert_eq!(pair.primary(NOW + 1_001), "a");
    assert_eq!(pair.primary(NOW + LEASE), "b");
}

/// The node has started and registers. The call hangs on its way, the node asks
/// again and gets a lease, and only then the plane takes the first one. The node
/// goes by the later lease, and the plane must not count on an earlier end.
#[test]
fn a_registration_that_comes_late_does_not_shorten_a_lease() {
    let pair = Pair::of_two();
    let start = |now| register(&pair.plane, "a", "http://a", "a", now);
    let answered = start(NOW + LEASE / 2);
    assert_eq!(granted(&answered), [("s0", false)]);
    start(NOW + 1);
    let ends = NOW + LEASE / 2 + LEASE;
    let b = pair.renewed(&pair.b, NOW + LEASE / 2);
    pair.renewed(&b, NOW + LEASE);
    assert_eq!(pair.primary(ends - 1), "a");
    assert_eq!(pair.primary(ends), "b");
}

/// As above, and another copy is made in between. The node goes on without a lease,
/// because it had the only one, until it hears otherwise.
#[test]
fn a_registration_that_comes_late_does_not_take_a_right_back() {
    let pair = Pair::new();
    let start = |now| register(&pair.plane, "a", "http://a", "a", now);
    let answered = start(NOW + 2);
    assert_eq!(granted(&answered), [("s0", true)]);
    pair.b_has_a_copy(NOW + 2);
    let late = start(NOW + 1);
    pair.renewed(&pair.b, NOW + LEASE / 2);
    assert_eq!(pair.primary(NOW + LEASE + 2), "a");
    assert!(pair.refusal().contains("has to come back first"));

    // A node that has really started says with its next renewal what it goes by.
    let next = pair.registered(&late, NOW + LEASE + 3);
    let next = pair.renewed(&next, NOW + LEASE + 4);
    assert_eq!(granted(&next), [("s0", false)]);
    pair.renewed(&pair.b, NOW + LEASE + 5);
    assert_eq!(pair.primary(NOW + 2 * LEASE + 4), "b");
}

/// One call finds that the lease has ended, and another that began before it is
/// only now at its turn.
#[test]
fn a_lease_that_was_found_ended_is_not_renewed() {
    let pair = Pair::of_two();
    let held = pair.renewed(&pair.a, NOW);
    pair.renewed(&pair.b, NOW + LEASE / 2);
    assert_eq!(pair.primary(NOW + LEASE), "b");
    let late = RenewNodeLeaseRequest {
        node_id: "a".into(),
        lease_token: held.lease_token,
        lease_ms: LEASE,
        grants_revision: held.control_revision,
        ..Default::default()
    };
    let refused = pair.plane.renew(late, NOW + LEASE - 1).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
}

/// The time of day does not say when `a` got its lease, so it has the whole length
/// again. `b` is the first to reach the plane.
#[test]
fn a_lease_goes_on_when_the_plane_starts_again() {
    let plane = StoredPlane::new("leases");
    // Its leases ended long ago by the time of day.
    let pair = Pair::of(plane.opened());
    pair.b_has_a_copy(NOW);
    let held = pair.renewed(&pair.a, NOW);
    assert_eq!(granted(&held), [("s0", false)]);
    let pair = plane.starts_again(pair);
    let now = pair.plane.now_ms();
    pair.renewed(&pair.b, now);
    assert_eq!(pair.primary(now), "a");
    pair.renewed(&pair.b, now + LEASE / 2);
    assert_eq!(pair.primary(now + LEASE), "b");
}

/// `a` had the only copy when the plane stopped, so it takes writes without a lease. The
/// plane has to know that when it is back, or it gives the shard to a copy without them.
#[test]
fn a_right_to_an_only_copy_is_known_when_the_plane_starts_again() {
    let plane = StoredPlane::new("only-copy");
    let pair = Pair::of(plane.opened());
    assert_eq!(granted(&pair.renewed(&pair.a, NOW)), [("s0", true)]);
    let pair = plane.starts_again(pair);
    let now = pair.plane.now_ms();
    pair.renewed(&pair.b, now);
    pair.b_has_a_copy(now);
    pair.renewed(&pair.b, now + LEASE / 2);
    assert_eq!(pair.primary(now + LEASE), "a");
    let why = pair.refusal();
    assert!(why.contains("has to come back first"), "{why}");
}

/// A plane with its state in a file, which goes with this.
struct StoredPlane(std::path::PathBuf);

impl StoredPlane {
    fn new(tag: &str) -> Self {
        let (process, now) = (std::process::id(), time_of_day_ms());
        let dir = format!("protomolt-control-{tag}-{process}-{now}");
        Self(std::env::temp_dir().join(dir))
    }

    fn opened(&self) -> DurableControlPlane {
        DurableControlPlane::open(self.0.join("state.json"), policy()).unwrap()
    }

    fn starts_again(&self, pair: Pair) -> Pair {
        let Pair { plane, a, b } = pair;
        drop(plane);
        let plane = self.opened();
        Pair { plane, a, b }
    }
}

impl Drop for StoredPlane {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
