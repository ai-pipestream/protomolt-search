//! Clusters that pass only through one of the places where the plane reads a proof
//! of a takeover (`took_over::needs_of_any`): without it, each of them waits for a
//! person, or leaves a copy that has nothing of its own waiting for one.

use super::*;

/// Seed 699: a copy that stands where a takeover's proof places it has nothing of its
/// own, so an image may go over it (`old_copies::with_records_of_its_own`).
#[test]
fn a_copy_a_proof_places_takes_an_image() {
    play(699);
}

/// Seed 2997: a copy on a node that is away, which a proof places, holds no takeover
/// back (`absent::has_all_since_a_takeover`).
#[test]
fn an_away_copy_a_proof_places_holds_no_takeover_back() {
    let cluster = played(2997);
    let waited = cluster.waited_for_an_unproven_takeover.get();
    assert_eq!(waited, 0, "{}", cluster.told);
}

/// Seed 2249: a ready copy that a proof places behind the primary's last report is
/// not one the plane cannot place (`unplaced::unplaced_copies`).
#[test]
fn a_copy_a_proof_places_is_not_unplaced() {
    let cluster = played(2249);
    let waited = cluster.waited_for_an_unproven_takeover.get();
    assert_eq!(waited, 0, "{}", cluster.told);
}
