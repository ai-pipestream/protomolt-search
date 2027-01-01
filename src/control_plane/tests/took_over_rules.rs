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
/// is before what the plane knows it had, so it proves nothing. `d` stands at 9
/// with as many rows (the record at 10 is a delete), and lacks that record.
#[test]
fn a_log_taken_in_before_the_confirmed_place_keeps_no_proof() {
    let plane = in_memory();
    let a = register(&plane, "a", "http://a", "a", 100);
    report_replica(&plane, &a, state(PRIMARY, 10, at("x", 10, &[], None)), 100);
    let c = register(&plane, "c", "http://c", "c", 100);
    report_replica(&plane, &c, state(REPLICA, 10, at("x", 10, &[], None)), 100);
    let d = register(&plane, "d", "http://d", "d", 100);
    report_replica(&plane, &d, state(REPLICA, 10, at("x", 9, &[], None)), 100);
    renew(&plane, &c, 5_000);
    renew(&plane, &d, 5_000);
    let (plan, _) = plane.reconcile(false, 10_101).unwrap();
    assert_eq!(
        primary_of(&plan).as_deref(),
        Some("c"),
        "{:?}",
        refused(&plan)
    );
    let lost = Lost { plane, c, d };
    waits_for_c(&lost.second_loss(&[at("y", 1, &[("x", 9)], Some(1))]));
}

/// After `c` took over and reported its log quiet at 1, the copy on `e` reports
/// `e_at` in `c`'s log, and then `e`'s node and `c` are lost. `d` stands where `c`
/// took over.
fn lost_with_an_absent_copy(e_at: LogPosition) -> ClusterPlan {
    let Lost { plane, c, d } = first_loss(in_memory(), 10, 10);
    report_replica(&plane, &c, state(PRIMARY, 10, quiet()), 10_200);
    let e = register(&plane, "e", "http://e", "e", 10_300);
    report_replica(&plane, &e, state(REPLICA, 10, e_at), 10_300);
    renew(&plane, &d, 14_000);
    plane.reconcile(false, 20_301).unwrap().0
}

/// A copy that stands where `c` took over has nothing of its own: that it is away
/// holds the takeover back no more than a copy in the followed log would.
#[test]
fn an_absent_copy_at_the_takeover_holds_nothing_back() {
    let plan = lost_with_an_absent_copy(at("y", 1, &[("x", 10)], None));
    let refused = refused(&plan);
    assert_eq!(primary_of(&plan).as_deref(), Some("d"), "{refused:?}");
}

/// `c` wrote two records after its quiet report, which reached `e` and not the
/// plane (a node from before the first-write barrier). The copy on `e` stands
/// beyond the clock of the takeover: the proof says nothing of it, and while it is
/// away the shard waits for it.
#[test]
fn an_absent_copy_past_the_takeover_clock_holds_the_takeover_back() {
    waits_for_c(&lost_with_an_absent_copy(at("y", 3, &[("x", 10)], None)));
}

/// `c` had read on to 12 of "x" when it took over, past the place the plane had
/// confirmed: a row and a delete that the lost primary had confirmed. `d` stands at 10,
/// with as many rows, and lacks both.
#[test]
fn a_copy_at_the_confirmed_place_lacks_what_the_new_primary_read_after_it() {
    let lost = first_loss(in_memory(), 10, 10);
    waits_for_c(&lost.second_loss(&[at("y", 1, &[("x", 12)], Some(1))]));
}
