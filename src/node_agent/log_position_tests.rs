//! The log position a copy states to the plane, which reads it as how much of
//! the primary's log the copy has.

use super::control::log_position_of;
use super::state::PlacedShard;
use crate::pb::{HealthResponse, ShardReplicaRole};

/// A copy that followed `a` through clock 8 of its log.
fn followed_a() -> PlacedShard {
    PlacedShard {
        installed: true,
        image_of: "a".to_string(),
        cursor_generation: 1,
        cursor_clock: 8,
        cursor_log: "log-of-a".to_string(),
        ..PlacedShard::default()
    }
}

fn stated(placed: &PlacedShard) -> Option<u64> {
    let replica = ShardReplicaRole::Replica as i32;
    let health = HealthResponse::default();
    log_position_of(replica, &health, Some(placed)).map(|position| position.clock)
}

#[test]
fn a_copy_states_the_place_its_catch_up_reached() {
    assert_eq!(stated(&followed_a()), Some(8));
}

/// `c` followed `a`, led, deleted a row of `a` and took others. When it follows
/// again, the cursor of its time as a copy does not say that it has what `a`
/// has, so it states nothing, also after a restart, until an image of the
/// primary replaces its rows.
#[test]
fn a_former_primary_states_no_place_until_its_next_image() {
    let led = PlacedShard {
        leads: true,
        ..followed_a()
    };
    assert_eq!(stated(&led), None);
    let text = toml::to_string(&led).unwrap();
    let started_again: PlacedShard = toml::from_str(&text).unwrap();
    assert_eq!(stated(&started_again), None, "after a restart");
    let imaged = PlacedShard {
        leads: false,
        cursor_clock: 12,
        ..started_again
    };
    assert_eq!(stated(&imaged), Some(12), "after its next image");
}
