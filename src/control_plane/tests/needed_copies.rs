//! When the cluster can do without the copy that a replaced shard has left on
//! a node, and when it needs that one again.

use super::leftover_copies::{drops_of, splitting};
use super::replaced::{action_of, children, parent, planning, HALF};
use super::*;
use crate::control_plane::state::{replica_key, ActionSpec};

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
fn queue_removal(plane: &DurableControlPlane, node: &NodeLease, shard: &str) {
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
    join(&split.plane);
    assert_eq!(split.dropping(), ["c", "b"]);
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
