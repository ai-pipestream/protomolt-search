use super::*;

const SEEDED: i32 = FloorPruneMode::SeededCap as i32;
const BOUNDED: i32 = FloorPruneMode::BoundedShared as i32;

/// A floor-pruning request with this mode, hop bound and seed depth.
fn pruning(mode: i32, hops: Option<u32>, depth: Option<u32>) -> RawDenseControls {
    RawDenseControls {
        floor_prune: Some(true),
        floor_prune_mode: mode,
        max_opportunistic_hops: hops,
        seed_depth_percent: depth,
        ..Default::default()
    }
}

#[test]
fn a_hop_bound_and_a_seed_depth_go_with_the_modes_that_read_them() {
    for sound in [
        pruning(0, None, None),
        pruning(SEEDED, None, None),
        pruning(SEEDED, None, Some(100)),
        pruning(0, None, Some(200)),
        pruning(BOUNDED, Some(1), None),
        pruning(BOUNDED, Some(64), Some(400)),
    ] {
        assert!(validate_raw_controls(&sound, None).is_ok(), "{sound:?}");
    }
    let unpruned = RawDenseControls {
        floor_prune: None,
        ..pruning(BOUNDED, Some(1), None)
    };
    let parents = RawDenseControls {
        collapse_parents: true,
        ..pruning(BOUNDED, Some(1), None)
    };
    let local = FloorPruneMode::LocalOnly as i32;
    let deep_unpruned = RawDenseControls {
        floor_prune: None,
        ..pruning(0, None, Some(200))
    };
    let deep_parents = RawDenseControls {
        collapse_parents: true,
        ..pruning(0, None, Some(200))
    };
    for (raw, why) in [
        (pruning(BOUNDED, None, None), "requires max_opportunistic"),
        (pruning(BOUNDED, Some(0), None), "must be at least 1"),
        (pruning(SEEDED, Some(1), None), "requires floor_prune_mode"),
        (pruning(local, Some(1), None), "requires floor_prune_mode"),
        (pruning(0, Some(1), None), "requires floor_prune_mode"),
        (pruning(local, None, Some(200)), "requires floor pruning"),
        (deep_unpruned, "requires floor pruning"),
        (deep_parents, "requires floor pruning"),
        (pruning(BOUNDED, Some(1), Some(99)), "at least 100"),
        (pruning(4, None, None), "unknown floor_prune_mode"),
        (unpruned, "requires floor_prune = true"),
        (parents, "collapse_parents"),
    ] {
        let refused = validate_raw_controls(&raw, None).unwrap_err();
        let DenseExecutionError::InvalidRequest(message) = refused else {
            panic!("{raw:?}: {refused:?}");
        };
        assert!(message.contains(why), "{raw:?}: {message}");
    }
}
