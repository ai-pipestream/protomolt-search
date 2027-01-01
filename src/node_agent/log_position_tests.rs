//! The log position a copy states to the plane, which reads it as how much of
//! the primary's log the copy has.

use super::control::log_position_of;
use super::state::PlacedShard;
use crate::pb::{HealthResponse, LogEnd, ShardReplicaRole};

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
/// has, so it states the tip of its own log, also after a restart, until an
/// image of the primary replaces its rows; with no clocked log, nothing.
#[test]
fn a_former_primary_states_its_own_log_until_its_next_image() {
    let led = PlacedShard {
        leads: true,
        ..followed_a()
    };
    assert_eq!(stated(&led), None, "a log with no clock");
    let replica = ShardReplicaRole::Replica as i32;
    let health = HealthResponse {
        wal_clocked: true,
        wal_high_watermark: 30,
        wal_log_id: "log-of-c".to_string(),
        ..HealthResponse::default()
    };
    let own = log_position_of(replica, &health, Some(&led)).unwrap();
    assert_eq!((own.clock, own.log_id.as_str()), (30, "log-of-c"));
    let text = toml::to_string(&led).unwrap();
    let started_again: PlacedShard = toml::from_str(&text).unwrap();
    let again = log_position_of(replica, &health, Some(&started_again));
    assert_eq!(again.map(|it| it.clock), Some(30), "after a restart");
    let imaged = PlacedShard {
        leads: false,
        cursor_clock: 12,
        ..started_again
    };
    assert_eq!(stated(&imaged), Some(12), "after its next image");
}

/// The plane made `c` the primary after it followed `a` through clock 8. Until its
/// own log names `a`'s log up to there, it states that place, not its own log: the
/// plane checks the takeover against it. A log that names `a`'s only up to an
/// earlier clock does not say that `c` has the rest.
#[test]
fn a_new_primary_states_the_followed_log_until_its_own_names_it() {
    let primary = ShardReplicaRole::Primary as i32;
    let own_log = |took_in: Vec<LogEnd>| HealthResponse {
        wal_clocked: true,
        wal_high_watermark: 30,
        wal_log_id: "log-of-c".to_string(),
        wal_took_in: took_in,
        ..HealthResponse::default()
    };
    let stated = |health: &HealthResponse| {
        let position = log_position_of(primary, health, Some(&followed_a())).unwrap();
        (position.log_id, position.clock)
    };
    let a_up_to = |end_clock: u64| LogEnd {
        log_id: "log-of-a".to_string(),
        end_clock,
    };
    let followed = ("log-of-a".to_string(), 8);
    assert_eq!(stated(&own_log(Vec::new())), followed, "not named yet");
    assert_eq!(
        stated(&own_log(vec![a_up_to(5)])),
        followed,
        "named at an earlier clock"
    );
    let named = stated(&own_log(vec![a_up_to(8)]));
    assert_eq!(named, ("log-of-c".to_string(), 30), "named up to its place");
}
