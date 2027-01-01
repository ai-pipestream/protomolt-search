//! The conditions under which the plane keeps no proof of a takeover, each on its
//! own: with any one left out, a copy that lacks rows of the new primary would be
//! promoted in its place.

use super::*;
use crate::control_plane::state::StoredReplica;

/// Change the plane's record of the copy on `node`.
fn mark(plane: &DurableControlPlane, node: &str, change: impl FnOnce(&mut StoredReplica)) {
    let mut state = plane.lock_state().unwrap();
    let copy = (state.replicas.values_mut())
        .find(|it| it.node_id == node)
        .unwrap();
    change(copy);
}

/// The shard stays with `c`, and the plane names why.
fn waits_for_c(plan: &ClusterPlan) {
    let why = refused(plan).expect("a refused promotion");
    assert_eq!(primary_of(plan).as_deref(), Some("c"), "{why}");
}

/// A copy made before another copy became the primary lacks the rows that primary
/// took since, whatever its position says.
#[test]
fn a_copy_of_an_earlier_primary_keeps_no_proof() {
    let lost = first_loss(in_memory(), 10, 10);
    mark(&lost.plane, "c", |c| c.is_of_an_earlier_primary = true);
    waits_for_c(&lost.second_loss(&[quiet()]));
}

/// A copy that its node kept with rows of its own, turning the primary's image
/// down, holds rows that the followed log lacks.
#[test]
fn a_copy_that_keeps_its_rows_keeps_no_proof() {
    let lost = first_loss(in_memory(), 10, 10);
    mark(&lost.plane, "c", |c| c.keeps_its_rows = true);
    waits_for_c(&lost.second_loss(&[quiet()]));
}

/// `c` was confirmed at 10 of "x" and took "x" in only up to 9: the place it names
/// is before what the plane knows it had, so it proves nothing.
#[test]
fn a_log_taken_in_before_the_confirmed_place_keeps_no_proof() {
    let lost = first_loss(in_memory(), 10, 10);
    waits_for_c(&lost.second_loss(&[at("y", 1, &[("x", 9)], Some(1))]));
}
