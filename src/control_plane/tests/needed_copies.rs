//! When the cluster can do without the copy that a replaced shard has left on
//! a node, and when it needs that one again.

use super::leftover_copies::{drops_of, splitting};
use super::replaced::{action_of, children, parent, planning, HALF};
use super::*;
use crate::control_plane::state::{replica_key, ActionSpec, StoredRole};

/// A shard with a copy on each of three nodes, which the first has split into
/// `left` and `right`. The lease of `c` is the first to end.
struct Split {
    plane: DurableControlPlane,
    a: NodeLease,
    b: NodeLease,
    c: NodeLease,
    left: ShardReplicaState,
    right: ShardReplicaState,
}

impl Split {
    fn new(policy: ControlPolicy) -> Self {
        let (plane, [a, b]) = planning(policy);
        let c = join(&plane);
        report_replica(&plane, &a, parent(ShardReplicaRole::Primary), 100);
        for node in [&b, &c] {
            report_replica(&plane, node, parent(ShardReplicaRole::Replica), 100);
        }
        let split = action_of(&plane, PlacementActionKind::SplitShard);
        let [left, right] = children(["left", "right"]);
        let outputs = vec![left.clone(), right.clone()];
        complete(&plane, &a, split, outputs, 100).unwrap();
        Self {
            plane,
            a,
            b,
            c,
            left,
            right,
        }
    }

    /// Three copies are asked for, and `c` is gone for good.
    fn without_the_third_node() -> Self {
        let split = Self::new(three_copies());
        split.lose_the_third_node();
        split
    }

    fn lose_the_third_node(&self) {
        self.plane.reconcile(false, self.c.expires_unix_ms).unwrap();
    }

    /// `node` has a ready copy of `shard` from now on.
    fn copied(&self, node: &NodeLease, shard: &ShardReplicaState) {
        let copy = ShardReplicaState {
            role: ShardReplicaRole::Replica as i32,
            ..shard.clone()
        };
        report_replica(&self.plane, node, copy, 100);
    }

    /// The shard that was split had this range, and not the whole hash space.
    fn as_if_it_had_been(&self, range: RangeInclusive<u64>) {
        let mut state = self.plane.lock_state().unwrap();
        let [parent] = state.replaced.as_mut_slice() else {
            panic!("one shard was replaced");
        };
        (parent.hash_lo, parent.hash_hi) = range.into_inner();
    }

    /// The nodes that are to remove their copy of the shard that was split.
    fn dropping(&self) -> Vec<String> {
        let drops = drops_of(&self.plane, "parent").into_iter();
        drops.map(|drop| drop.target_node_id).collect()
    }
}

fn three_copies() -> ControlPolicy {
    ControlPolicy {
        replication_factor: 3,
        ..splitting()
    }
}

fn join(plane: &DurableControlPlane) -> NodeLease {
    register(plane, "c", "http://c", "c", 0)
}

/// `node` is to remove its copy of `shard`.
pub(super) fn queue_removal(plane: &DurableControlPlane, node: &NodeLease, shard: &str) {
    let mut state = plane.lock_state().unwrap();
    let copy = state.replicas[&replica_key(shard, &node.node_id)].clone();
    let removal = ActionSpec {
        kind: PlacementActionKind::DropReplica,
        peer_shard_id: String::new(),
        peer_source_generation: 0,
        target_node_id: node.node_id.clone(),
        target_generation: copy.generation,
        reason: "a test asks for it",
        child_slot_ranges: Vec::new(),
    };
    DurableControlPlane::push_action(&mut state, &copy, removal).unwrap();
}

/// The outputs never get as many copies as the policy asks for. A node that
/// has them all needs no old one beside them.
#[test]
fn a_node_that_has_copied_every_output_drops_its_old_copy() {
    let split = Split::without_the_third_node();
    split.copied(&split.b, &split.left);
    assert!(split.dropping().is_empty(), "half of the rows");
    split.copied(&split.b, &split.right);
    assert_eq!(split.dropping(), ["b"]);
}

/// One node has removed its old copy before the other one may, and the plane
/// still knows of that one.
#[test]
fn each_old_copy_goes_in_its_own_time() {
    let split = Split::new(three_copies());
    split.copied(&split.b, &split.left);
    split.copied(&split.b, &split.right);
    let [removal] = &drops_of(&split.plane, "parent")[..] else {
        panic!("the copy on b alone");
    };
    complete(&split.plane, &split.b, removal.action_id, vec![], 100).unwrap();
    assert!(split.dropping().is_empty());
    split.copied(&split.c, &split.left);
    split.copied(&split.c, &split.right);
    assert_eq!(split.dropping(), ["c"]);
}

/// Neither node has every row, and none of the outputs is on three.
#[test]
fn halves_on_two_nodes_do_not_stand_in_for_an_old_copy() {
    let split = Split::new(three_copies());
    split.copied(&split.b, &split.left);
    split.copied(&split.c, &split.right);
    assert!(split.dropping().is_empty());
}

/// One of the outputs was split again, while the other nodes were away: its
/// halves count in its place.
#[test]
fn an_output_that_was_split_again_counts_by_its_own_outputs() {
    let mut split = Split::new(three_copies());
    let away = split.b.expires_unix_ms;
    split.a = register(&split.plane, "a", "http://a", "a", away - 1);
    let grown = ShardReplicaState {
        rows: 101,
        ..split.left.clone()
    };
    report_replica(&split.plane, &split.a, grown, away);
    let (plan, _) = split.plane.reconcile(false, away).unwrap();
    let kind = PlacementActionKind::SplitShard as i32;
    let again = plan.actions.iter().find(|action| action.kind == kind);
    let again = again.expect("the split of the left half");
    let range = |lo, hi, rows| action_output("", again.target_generation, lo, hi, rows);
    let mut quarters = [range(0, HALF / 2, 50), range(HALF / 2 + 1, HALF, 51)];
    for (i, quarter) in quarters.iter_mut().enumerate() {
        quarter.shard_id = format!("left-{i}");
        quarter.slot_offset = again.child_slot_ranges[i].slot_offset;
        quarter.slot_limit = Some(again.child_slot_ranges[i].slot_limit);
    }
    let outputs = quarters.to_vec();
    complete(&split.plane, &split.a, again.action_id, outputs, away).unwrap();

    split.b = register(&split.plane, "b", "http://b", "b", 100);
    split.copied(&split.b, &split.right);
    assert!(split.dropping().is_empty(), "no copy of the left half");
    split.copied(&split.b, &quarters[0]);
    assert!(split.dropping().is_empty(), "no copy of the second quarter");
    split.copied(&split.b, &quarters[1]);
    assert_eq!(split.dropping(), ["b"]);
}

/// One of the outputs was merged with a shard beside the old range. The merged
/// one has its rows, and counts.
#[test]
fn an_output_that_was_merged_with_a_neighbor_counts_as_the_merged_shard() {
    let split = Split::without_the_third_node();
    // `right` reaches past the end, as one does after such a merge.
    split.as_if_it_had_been(0..=HALF + HALF / 2);
    split.copied(&split.b, &split.left);
    assert!(split.dropping().is_empty(), "no copy of the merged one");
    split.copied(&split.b, &split.right);
    assert_eq!(split.dropping(), ["b"]);
}

/// The shards beside the old range have none of its rows.
#[test]
fn the_neighbors_of_the_old_range_do_not_count() {
    let split = Split::without_the_third_node();
    split.as_if_it_had_been(0..=HALF);
    split.copied(&split.b, &split.left);
    assert_eq!(split.dropping(), ["b"]);

    let split = Split::without_the_third_node();
    split.as_if_it_had_been(HALF + 1..=u64::MAX);
    split.copied(&split.b, &split.right);
    assert_eq!(split.dropping(), ["b"]);
}

/// No split or merge ends like that. If one did, the old copy would be all
/// there is.
#[test]
fn an_old_copy_stays_while_no_output_is_on_record() {
    let split = Split::new(splitting());
    split.plane.lock_state().unwrap().replicas.clear();
    assert!(split.dropping().is_empty());
}

/// The node is away while the plane waits for its removal. By the time that
/// it is back, one of the others is lost, and its old copy is needed again.
#[test]
fn a_removal_is_taken_back_when_a_node_of_the_outputs_is_lost() {
    let split = Split::new(splitting());
    split.copied(&split.c, &split.left);
    split.copied(&split.c, &split.right);
    assert_eq!(split.dropping(), ["b", "c"]);
    let first = drops_of(&split.plane, "parent")[0].action_id;
    split.lose_the_third_node();
    assert_eq!(split.dropping(), ["c"], "that has the outputs itself");
    let late = complete(&split.plane, &split.b, first, Vec::new(), 100).unwrap_err();
    assert_eq!(late.code(), tonic::Code::NotFound);
    let c = join(&split.plane);
    // It can have come back with another disk.
    split.copied(&c, &split.left);
    assert!(
        split.dropping().is_empty(),
        "nobody knows of its right half"
    );
    split.copied(&c, &split.right);
    assert_eq!(split.dropping(), ["b", "c"]);
}

/// So is one whose own new copy has to be made again.
#[test]
fn a_removal_is_taken_back_when_the_new_copy_beside_it_is_behind_again() {
    let split = Split::without_the_third_node();
    split.copied(&split.b, &split.left);
    split.copied(&split.b, &split.right);
    assert_eq!(split.dropping(), ["b"]);
    let replaced = ShardReplicaState {
        ready: false,
        ..split.right.clone()
    };
    split.copied(&split.b, &replaced);
    assert!(split.dropping().is_empty());
    split.copied(&split.b, &split.right);
    assert_eq!(split.dropping(), ["b"]);
}

/// A new copy that is to be removed as well is no replacement.
#[test]
fn a_new_copy_that_is_to_go_does_not_stand_in_for_an_old_one() {
    let split = Split::new(splitting());
    split.copied(&split.c, &split.left);
    split.copied(&split.c, &split.right);
    queue_removal(&split.plane, &split.c, "right");
    assert!(split.dropping().is_empty());
}

/// `c` has the primary of one output, so `a` is to remove its own copy. It does,
/// and `c` is lost before it can say so. The plane makes that copy the primary
/// again, and the old ones stay until `a` says that it has it.
#[test]
fn a_new_copy_that_may_be_gone_already_does_not_stand_in_for_an_old_one() {
    let split = Split::new(ControlPolicy {
        replication_factor: 1,
        ..splitting()
    });
    split.copied(&split.c, &split.left);
    let mut state = split.plane.lock_state().unwrap();
    for (node_id, role) in [("a", StoredRole::Replica), ("c", StoredRole::Primary)] {
        let held = state.replicas.get_mut(&replica_key("left", node_id));
        held.unwrap().role = role;
    }
    drop(state);
    queue_removal(&split.plane, &split.a, "left");
    assert_eq!(split.dropping(), ["b", "c"]);
    split.lose_the_third_node();
    assert!(split.dropping().is_empty());
    report_replica(&split.plane, &split.a, split.left.clone(), 100);
    assert_eq!(split.dropping(), ["b", "c"]);
}

/// The copy was to go before the split, when the shard had others.
#[test]
fn a_removal_from_before_the_split_waits_too() {
    let (plane, [a, b]) = planning(splitting());
    report_replica(&plane, &a, parent(ShardReplicaRole::Primary), 100);
    report_replica(&plane, &b, parent(ShardReplicaRole::Replica), 100);
    let split = action_of(&plane, PlacementActionKind::SplitShard);
    queue_removal(&plane, &b, "parent");
    let outputs = children(["left", "right"]).to_vec();
    complete(&plane, &a, split, outputs, 100).unwrap();
    assert!(drops_of(&plane, "parent").is_empty());
}

/// `a` has closed its shard and is away. `b` has copied it, and `a` is to remove
/// its own copy when it is back. The lease of `b` ends after the other.
pub(super) fn moved_away() -> (DurableControlPlane, [NodeLease; 2]) {
    let (plane, [a, _]) = planning(ControlPolicy {
        replication_factor: 1,
        ..Default::default()
    });
    report(&plane, &a, "s0", ShardReplicaRole::Primary, 10, 1, 100);
    let b = register(&plane, "b", "http://b", "b", a.expires_unix_ms - 1);
    let (plan, _) = plane.reconcile(false, a.expires_unix_ms).unwrap();
    let [copy] = plan.actions.as_slice() else {
        panic!("one copy: {:?}", plan.actions);
    };
    let copied = replica_state("s0", ShardReplicaRole::Replica, 10, 1, 0..=u64::MAX);
    stops_writes(&plane, "a", copy.action_id);
    complete(&plane, &b, copy.action_id, vec![copied], a.expires_unix_ms).unwrap();
    (plane, [a, b])
}

/// The nodes that are to remove a copy at `now`, once the plane has gone over
/// its record, and the node of the primary.
pub(super) fn removals_at(plane: &DurableControlPlane, now: u64) -> (Vec<String>, String) {
    let (plan, _) = plane.reconcile(false, now).unwrap();
    let kind = PlacementActionKind::DropReplica as i32;
    let removals = plan.actions.into_iter().filter(|one| one.kind == kind);
    let role = ShardReplicaRole::Primary as i32;
    let mut primaries = plan.replicas.into_iter().filter(|one| one.role == role);
    let primary = primaries.next().expect("a primary").node_id;
    (removals.map(|one| one.target_node_id).collect(), primary)
}

/// The node with the replacement is lost while the first one is away. What the
/// first one has left is the only copy, and it asks for its actions as soon as
/// it is back.
#[test]
fn a_replaced_copy_stays_when_its_replacement_is_lost() {
    let (plane, [_, b]) = moved_away();
    let lost = b.expires_unix_ms;
    assert_eq!(
        removals_at(&plane, lost - 1),
        (vec!["a".into()], "b".into())
    );
    assert_eq!(removals_at(&plane, lost), (vec![], "b".into()));
    let a = register(&plane, "a", "http://a", "a", lost + 1);
    assert_eq!(removals_at(&plane, lost + 1), (vec![], "b".into()));
    report(&plane, &a, "s0", ShardReplicaRole::Replica, 10, 1, lost + 1);
    assert_eq!(removals_at(&plane, lost + 1), (vec![], "a".into()));
}

/// A replacement that is not ready does not count.
#[test]
fn a_replaced_copy_goes_while_a_ready_one_is_there() {
    let (plane, [a, b]) = moved_away();
    let back = a.expires_unix_ms;
    register(&plane, "a", "http://a", "a", back);
    let is_to_go = |plane: &DurableControlPlane| removals_at(plane, back).0 == ["a"];
    assert!(is_to_go(&plane));
    let mut broken = replica_state("s0", ShardReplicaRole::Primary, 10, 1, 0..=u64::MAX);
    broken.ready = false;
    report_replica(&plane, &b, broken, back);
    assert!(!is_to_go(&plane));
}
