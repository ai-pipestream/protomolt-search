//! The live reshard's range and shard-map rules.

use super::cutover::children_map;
use super::{LiveChild, LiveReshardState};
use crate::config::{ShardMap, ShardMapShard};
use crate::derived::DerivedColumnConfig;
use crate::placement::{Placement, PlacementNodeConfig, PlacementTreeConfig};

fn child(addr: &str, hash_lo: u64, hash_hi: u64) -> LiveChild {
    LiveChild {
        addr: addr.to_string(),
        replica: Some(format!("{addr}-replica")),
        hash_lo,
        hash_hi,
        slot_offset: hash_lo,
        base_vectors: 0,
        base_document_slots: 0,
        applied_vectors: 0,
        applied_documents: 0,
    }
}

/// A reshard of the shard at `http://source:1` over `source`, from
/// generation 7 to 8.
fn state(source: (u64, u64), children: &[(u64, u64)]) -> LiveReshardState {
    LiveReshardState {
        source: "http://source:1".to_string(),
        source_hash_lo: source.0,
        source_hash_hi: source.1,
        source_slot_offset: None,
        source_wal_generation: 1,
        source_clock: 0,
        source_log_id: "source-log".to_string(),
        old_topology_generation: 7,
        new_topology_generation: 8,
        children: children
            .iter()
            .enumerate()
            .map(|(index, (lo, hi))| child(&format!("http://child-{index}:1"), *lo, *hi))
            .collect(),
    }
}

#[test]
fn children_tile_the_source_range_wherever_it_lies() {
    for (source, children) in [
        ((0, u64::MAX), vec![(0, 9), (10, u64::MAX)]),
        ((100, 199), vec![(100, 149), (150, 199)]),
        ((100, 199), vec![(150, 199), (100, 149)]),
        ((0, 99), vec![(0, 0), (1, 98), (99, 99)]),
        ((200, u64::MAX), vec![(200, 299), (300, u64::MAX)]),
        ((5, 5), vec![(5, 5)]),
    ] {
        let state = state(source, &children);
        assert_eq!(
            state.validate_child_ranges(),
            Ok(()),
            "{source:?} {children:?}"
        );
    }
}

#[test]
fn children_that_do_not_tile_the_source_range_refuse() {
    for (source, children, cause) in [
        ((100, 199), vec![], "at least one child"),
        ((199, 100), vec![(100, 199)], "is inverted"),
        (
            (100, 199),
            vec![(0, 149), (150, 199)],
            "gap, overlap, or inversion at 0..=149",
        ),
        (
            (100, 199),
            vec![(101, 149), (150, 199)],
            "gap, overlap, or inversion at 101..=149",
        ),
        (
            (100, 199),
            vec![(100, 148), (150, 199)],
            "gap, overlap, or inversion at 150..=199",
        ),
        (
            (100, 199),
            vec![(100, 150), (150, 199)],
            "gap, overlap, or inversion at 150..=199",
        ),
        (
            (100, 199),
            vec![(100, 99), (100, 199)],
            "gap, overlap, or inversion at 100..=99",
        ),
        (
            (100, 199),
            vec![(100, 149), (150, 198)],
            "end at 198, not at the source's 199",
        ),
        (
            (100, 199),
            vec![(100, 149), (150, u64::MAX)],
            "not at the source's 199",
        ),
        (
            (0, u64::MAX),
            vec![(0, u64::MAX), (0, 9)],
            "gap, overlap, or inversion",
        ),
    ] {
        let error = state(source, &children)
            .validate_child_ranges()
            .expect_err("the children do not tile the source");
        assert!(error.contains(cause), "{source:?} {children:?}: {error}");
    }
}

fn shard(
    addr: &str,
    slot_offset: u64,
    range: Option<(u64, u64)>,
    placement: Option<u64>,
) -> ShardMapShard {
    ShardMapShard {
        addr: addr.to_string(),
        replica: None,
        slot_offset: Some(slot_offset),
        slot_limit: None,
        hash_lo: range.map(|range| range.0),
        hash_hi: range.map(|range| range.1),
        placement,
    }
}

/// The placement codes of [`tree`]'s two leaves.
fn leaf_codes() -> (u64, u64) {
    let placement = Placement::validate(&tree()).unwrap();
    let code = |name: &str| placement.leaf_by_name(name).unwrap().code as u64;
    (code("old"), code("rest"))
}

fn tree() -> PlacementTreeConfig {
    let leaf = |name: &str, cel: Option<&str>| PlacementNodeConfig {
        name: name.to_string(),
        cel: cel.map(str::to_string),
        ..Default::default()
    };
    PlacementTreeConfig {
        column: "placement".to_string(),
        level_bits: 0,
        nodes: vec![leaf("old", Some("year < 2000")), leaf("rest", None)],
    }
}

/// A placed four-shard map at generation 7. The source, written without
/// a scheme, is the middle of the three shards that tile the "old" leaf.
fn live_map() -> ShardMap {
    let (old, rest) = leaf_codes();
    ShardMap {
        generation: 7,
        shards: vec![
            shard("http://low:1", 1_000, Some((0, 99)), Some(old)),
            shard("source:1", 2_000, Some((100, 199)), Some(old)),
            shard("http://high:1", 3_000, Some((200, u64::MAX)), Some(old)),
            shard("http://other:1", 4_000, Some((0, u64::MAX)), Some(rest)),
        ],
        placement: Some(tree()),
        derived: vec![DerivedColumnConfig {
            name: "decade".to_string(),
            kind: "i64".to_string(),
            expression: "year / 10".to_string(),
            disclosure: "inputs".to_string(),
        }],
    }
}

#[test]
fn the_children_take_the_sources_entry_and_the_rest_of_the_map_is_kept() {
    let live = live_map();
    let (old, rest) = leaf_codes();
    let state = state((100, 199), &[(150, 199), (100, 149)]);
    let map = children_map(&live, &state).unwrap();
    assert_eq!(map.generation, 8);
    assert_eq!(map.placement, live.placement);
    assert_eq!(map.derived, live.derived);
    let entries: Vec<_> = map
        .shards
        .iter()
        .map(|shard| {
            let range = shard.hash_lo.zip(shard.hash_hi).unwrap();
            (
                shard.addr.as_str(),
                shard.replica.as_deref(),
                range,
                shard.placement,
            )
        })
        .collect();
    assert_eq!(
        entries,
        [
            ("http://low:1", None, (0, 99), Some(old)),
            (
                "http://child-0:1",
                Some("http://child-0:1-replica"),
                (150, 199),
                Some(old)
            ),
            (
                "http://child-1:1",
                Some("http://child-1:1-replica"),
                (100, 149),
                Some(old)
            ),
            ("http://high:1", None, (200, u64::MAX), Some(old)),
            ("http://other:1", None, (0, u64::MAX), Some(rest)),
        ]
    );
    assert_eq!(
        (map.shards[1].slot_offset, map.shards[2].slot_offset),
        (Some(150), Some(100))
    );
}

#[test]
fn a_live_map_the_children_cannot_enter_refuses() {
    let stale = ShardMap {
        generation: 6,
        ..live_map()
    };
    let mut moved = live_map();
    moved.shards[1].addr = "http://elsewhere:1".to_string();
    let mut resized = live_map();
    resized.shards[1].hash_hi = Some(198);
    let mut unranged = live_map();
    (unranged.shards[1].hash_lo, unranged.shards[1].hash_hi) = (None, None);
    let mut unnamed = live_map();
    unnamed.shards[2].slot_offset = None;
    for (live, cause) in [
        (stale, "is at generation 6"),
        (moved, "has no shard at the source http://source:1"),
        (resized, "the range 100..=198"),
        (unranged, "no hash range"),
        (unnamed, "no slot_offset for the shard at http://high:1"),
    ] {
        let error = children_map(&live, &state((100, 199), &[(100, 149), (150, 199)]))
            .expect_err("the map does not hold the source as recorded");
        assert!(error.contains(cause), "{error}");
    }
}

/// The children enter a map that other shards already serve from, so a
/// child that names a sibling's endpoint or first id is refused with the
/// rest of what the coordinator would refuse, before the map is written
/// anywhere.
#[test]
fn children_the_coordinator_would_not_serve_next_to_the_siblings_refuse() {
    let reshard = || state((100, 199), &[(100, 149), (150, 199)]);
    let mut at_a_sibling = reshard();
    at_a_sibling.children[0].addr = "low:1".to_string();
    let mut replica_at_a_sibling = reshard();
    replica_at_a_sibling.children[1].replica = Some("http://other:1".to_string());
    let mut twins = reshard();
    twins.children[1].addr = twins.children[0].addr.clone();
    let mut at_a_siblings_id = reshard();
    at_a_siblings_id.children[0].slot_offset = 1_000;
    for (state, cause) in [
        (at_a_sibling, "duplicate topology endpoint \"http://low:1\""),
        (
            replica_at_a_sibling,
            "duplicate topology endpoint \"http://other:1\"",
        ),
        (twins, "duplicate topology endpoint \"http://child-0:1\""),
        (at_a_siblings_id, "both start at id 1000"),
    ] {
        let error =
            children_map(&live_map(), &state).expect_err("the coordinator would refuse this map");
        assert!(error.contains(cause), "{error}");
    }
    let mut untiled = live_map();
    untiled.shards[2].hash_lo = Some(201);
    let error = children_map(&untiled, &reshard()).expect_err("the live map has a gap");
    assert!(error.contains("gap or overlap"), "{error}");
}
