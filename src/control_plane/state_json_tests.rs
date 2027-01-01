use crate::pb::{NodeResidency, PlacementActionKind};
use crate::wal::MadeFrom;

use super::clock::time_of_day_ms;
use super::state::{
    StoredAction, StoredCapacity, StoredForcedPromotion, StoredGrant, StoredLogPosition,
    StoredNode, StoredNodeState, StoredRefusal, StoredReplaced, StoredReplica, StoredRole,
    StoredRoute, StoredState, StoredTopology,
};
use super::took_over::StoredTakeover;

use super::*;

fn complete_nodes() -> (StoredNode, StoredNode) {
    let capacity = StoredCapacity {
        disk_bytes: (1u64 << 53) + 10_000,
        used_disk_bytes: (1u64 << 53) + 4_321,
        memory_bytes: (1u64 << 53) + 8_192,
        search_threads: 3,
        failure_domain: "rack/ß".into(),
        scan_bytes_per_second: (1u64 << 53) + 987,
        scan_rate_observed_unix_ms: (1u64 << 53) + 123_456,
        scan_rate_samples: 17,
        scan_rate_window_ms: 2_000,
        residency: NodeResidency::Server as i32,
    };
    let node_a = StoredNode {
        node_id: "node/α".into(),
        addr: "http://node-a:9000".into(),
        state: StoredNodeState::Active,
        lease_token: u64::MAX - 2,
        expires_unix_ms: (1u64 << 53) + 900_000,
        lease_ms: (1u64 << 53) + 15_000,
        capacity: capacity.clone(),
        heard: (1u64 << 53) + 3,
        grants: [
            (
                "shard-a".to_string(),
                StoredGrant {
                    revision: (1u64 << 53) + 5,
                    outlasting: Some((1u64 << 53) + 1),
                },
            ),
            (
                "shard-b".to_string(),
                StoredGrant {
                    revision: 7,
                    outlasting: None,
                },
            ),
        ]
        .into(),
    };
    let node_b = StoredNode {
        node_id: "node z".into(),
        addr: "https://node-b:9443/".into(),
        state: StoredNodeState::Draining,
        lease_token: u64::MAX - 1,
        expires_unix_ms: (1u64 << 53) + 900_001,
        lease_ms: 0,
        capacity: StoredCapacity {
            residency: NodeResidency::Device as i32,
            ..capacity
        },
        heard: 0,
        grants: Default::default(),
    };
    (node_a, node_b)
}

fn complete_takeover() -> StoredTakeover {
    StoredTakeover {
        log_id: "log-a".into(),
        wal_generation: (1u64 << 53) + 7,
        clock: (1u64 << 53) + 3,
        followed: StoredLogPosition {
            log_id: "log-followed".into(),
            wal_generation: (1u64 << 53) + 5,
            clock: (1u64 << 53) + 4,
            made_from: None,
            earlier: Vec::new(),
            took_in: Vec::new(),
            quiet_since: Some((1u64 << 53) + 2),
        },
    }
}

fn complete_log_position() -> StoredLogPosition {
    StoredLogPosition {
        log_id: "log-a".into(),
        wal_generation: (1u64 << 53) + 7,
        clock: (1u64 << 53) + 9,
        made_from: Some(MadeFrom {
            wal_generation: (1u64 << 53) + 6,
            log_id: "log-before".into(),
            end_clock: (1u64 << 53) + 8,
            clock: (1u64 << 53) + 7,
            earlier: Vec::new(),
            quiet_since: None,
        }),
        earlier: Vec::new(),
        took_in: Vec::new(),
        quiet_since: None,
    }
}

fn complete_replicas(node_a: &StoredNode, node_b: &StoredNode) -> (StoredReplica, StoredReplica) {
    let replica_a = StoredReplica {
        shard_id: "shard-a".into(),
        node_id: node_a.node_id.clone(),
        addr: node_a.addr.clone(),
        generation: 7,
        hash_lo: 0,
        hash_hi: 99,
        slot_offset: (1u64 << 53) + 11,
        slot_limit: None,
        rows: (1u64 << 53) + 101,
        bytes: (1u64 << 53) + 2_020,
        role: StoredRole::Primary,
        ready: true,
        scoring_fingerprint: "score-a".into(),
        analysis_fingerprint: "analysis-a".into(),
        immutable_segments: 4,
        tombstones: (1u64 << 53) + 5,
        log_position: Some(complete_log_position()),
        rows_past_position: (1u64 << 53) + 13,
        parts_past_position: (1u64 << 53) + 15,
        first_log_id: Some("log-first".into()),
        confirmed: true,
        closed: String::new(),
        closed_for: 1,
        asks_to_close_for: 2,
        removed: false,
        given_up: false,
        configured: false,
        is_of_an_earlier_primary: false,
        keeps_its_rows: false,
        took_over: Some(complete_takeover()),
        primary_reports: 0,
    };
    let replica_b = StoredReplica {
        shard_id: "shard-a".into(),
        node_id: node_b.node_id.clone(),
        addr: node_b.addr.clone(),
        generation: 8,
        hash_lo: 0,
        hash_hi: 99,
        slot_offset: (1u64 << 53) + 12,
        slot_limit: None,
        rows: (1u64 << 53) + 100,
        bytes: (1u64 << 53) + 2_000,
        role: StoredRole::Replica,
        ready: false,
        scoring_fingerprint: "score-b".into(),
        analysis_fingerprint: "analysis-b".into(),
        immutable_segments: 2,
        tombstones: (1u64 << 53) + 3,
        log_position: None,
        rows_past_position: 0,
        parts_past_position: 0,
        first_log_id: None,
        confirmed: false,
        closed: "the log is damaged".into(),
        closed_for: 0,
        asks_to_close_for: 0,
        removed: true,
        given_up: true,
        configured: true,
        is_of_an_earlier_primary: true,
        keeps_its_rows: false,
        took_over: None,
        primary_reports: 0,
    };
    (replica_a, replica_b)
}

fn complete_action() -> StoredAction {
    StoredAction {
        action_id: u64::MAX - 1,
        kind: PlacementActionKind::CopyReplica as i32,
        shard_id: "shard-a".into(),
        peer_shard_id: "peer-a".into(),
        peer_source_generation: 6,
        source_node_id: "node/α".into(),
        target_node_id: "node z".into(),
        source_generation: 7,
        target_generation: 8,
        hash_lo: 0,
        hash_hi: 99,
        reason: "rebalance exactly".into(),
        child_slot_ranges: vec![(1 << 20, 2 << 20), (2 << 20, 3 << 20)],
    }
}

/// A complete nondefault state.
fn complete_state() -> StoredState {
    let (node_a, node_b) = complete_nodes();
    let (replica_a, replica_b) = complete_replicas(&node_a, &node_b);
    let left_behind = replica_b.clone();
    let route = |addr: &str, replica: Option<&str>, lo, hi| StoredRoute {
        addr: addr.into(),
        replica: replica.map(str::to_owned),
        hash_lo: lo,
        hash_hi: hi,
        slot_offset: Some(1 << 20),
    };
    StoredState {
        format: 1,
        collection: "books/2026".into(),
        state_id: "0123456789abcdef0123456789abcdef".into(),
        revision: u64::MAX,
        next_token: u64::MAX,
        next_action: u64::MAX,
        topology: StoredTopology {
            generation: 3,
            routes: vec![
                route("http://node-a:9000", Some("replica-a"), 0, 99),
                route("https://node-b:9443/", None, 100, u64::MAX),
            ],
        },
        history: vec![
            StoredTopology {
                generation: 1,
                routes: vec![route("old-a", None, 0, u64::MAX)],
            },
            StoredTopology {
                generation: 2,
                routes: vec![route("old-b", Some(""), 0, u64::MAX)],
            },
        ],
        nodes: [
            (node_a.node_id.clone(), node_a),
            (node_b.node_id.clone(), node_b),
        ]
        .into_iter()
        .collect(),
        replicas: [
            (
                format!("{}\0{}", replica_a.shard_id, replica_a.node_id),
                replica_a,
            ),
            (
                format!("{}\0{}", replica_b.shard_id, replica_b.node_id),
                replica_b,
            ),
        ]
        .into_iter()
        .collect(),
        actions: vec![complete_action()],
        completed_actions: [3, 9].into_iter().collect(),
        refused: vec![StoredRefusal {
            shard_id: "shard-b".into(),
            kind: PlacementActionKind::SplitShard as i32,
            reason: "shard \"shard-c\" states no slot limit".into(),
        }],
        forced_promotions: vec![complete_forced_promotion()],
        replaced: vec![StoredReplaced {
            shard_id: "shard-z".into(),
            generation: u64::MAX,
            hash_lo: 1,
            hash_hi: u64::MAX,
            slot_offset: (1u64 << 53) + 7,
            first_log_id: Some("log-0".into()),
            copies: vec![left_behind],
        }],
    }
}

/// A forced promotion with every field set but the promoted position.
fn complete_forced_promotion() -> StoredForcedPromotion {
    StoredForcedPromotion {
        shard_id: "shard-a".into(),
        node_id: "node-b".into(),
        replaced_node_id: "node-a".into(),
        records_given_up: Some((1u64 << 53) + 11),
        replaced_position: Some(StoredLogPosition {
            log_id: "log-a".into(),
            wal_generation: 3,
            clock: (1u64 << 53) + 13,
            made_from: None,
            earlier: Vec::new(),
            took_in: Vec::new(),
            quiet_since: None,
        }),
        promoted_position: None,
        unix_ms: 1_700_000_000_000,
    }
}

fn assert_absent_fields_default_and_round_trip() {
    let mut old_value = serde_json::to_value(complete_state()).unwrap();
    old_value.as_object_mut().unwrap().remove("collection");
    old_value
        .as_object_mut()
        .unwrap()
        .remove("completed_actions");
    old_value.as_object_mut().unwrap().remove("refused");
    old_value
        .as_object_mut()
        .unwrap()
        .remove("forced_promotions");
    old_value.as_object_mut().unwrap().remove("replaced");
    for node in old_value["nodes"].as_object_mut().unwrap().values_mut() {
        let capacity = node["capacity"].as_object_mut().unwrap();
        for field in [
            "scan_bytes_per_second",
            "scan_rate_observed_unix_ms",
            "scan_rate_samples",
            "scan_rate_window_ms",
            "residency",
        ] {
            capacity.remove(field);
        }
    }
    old_value["actions"][0]
        .as_object_mut()
        .unwrap()
        .remove("peer_source_generation");
    old_value["actions"][0]
        .as_object_mut()
        .unwrap()
        .remove("child_slot_ranges");
    let old: StoredState = serde_json::from_value(old_value).unwrap();
    assert_eq!(old.collection, "");
    assert!(old.completed_actions.is_empty());
    assert!(old.nodes.values().all(|node| {
        node.capacity.scan_bytes_per_second == 0
            && node.capacity.scan_rate_observed_unix_ms == 0
            && node.capacity.scan_rate_samples == 0
            && node.capacity.scan_rate_window_ms == 0
            && node.capacity.residency == 0
    }));
    assert_eq!(old.actions[0].peer_source_generation, 0);
    assert!(old.actions[0].child_slot_ranges.is_empty());
    assert!(old.refused.is_empty());
    assert!(old.forced_promotions.is_empty());
    assert!(old.replaced.is_empty());
    let restored: StoredState = serde_json::from_slice(&serde_json::to_vec(&old).unwrap()).unwrap();
    assert_eq!(
        serde_json::to_vec(&restored).unwrap(),
        serde_json::to_vec(&old).unwrap()
    );
}

fn assert_unknown_fields_are_refused_at_every_level() {
    for level in [
        "state", "topology", "route", "node", "capacity", "replica", "action", "replaced",
    ] {
        let mut value = serde_json::to_value(complete_state()).unwrap();
        let object = match level {
            "state" => value.as_object_mut().unwrap(),
            "topology" => value["topology"].as_object_mut().unwrap(),
            "route" => value["topology"]["routes"][0].as_object_mut().unwrap(),
            "node" => value["nodes"]
                .as_object_mut()
                .unwrap()
                .values_mut()
                .next()
                .unwrap()
                .as_object_mut()
                .unwrap(),
            "capacity" => value["nodes"]
                .as_object_mut()
                .unwrap()
                .values_mut()
                .next()
                .unwrap()["capacity"]
                .as_object_mut()
                .unwrap(),
            "replica" => value["replicas"]
                .as_object_mut()
                .unwrap()
                .values_mut()
                .next()
                .unwrap()
                .as_object_mut()
                .unwrap(),
            "action" => value["actions"][0].as_object_mut().unwrap(),
            "replaced" => value["replaced"][0].as_object_mut().unwrap(),
            _ => unreachable!(),
        };
        object.insert("future_decision".into(), serde_json::json!(7));
        let error = serde_json::from_value::<StoredState>(value).unwrap_err();
        assert!(
            error.to_string().contains("unknown field"),
            "{level}: {error}"
        );
    }
}

fn assert_damaged_state_is_refused_without_rewrite() {
    let root = std::env::temp_dir().join(format!(
        "control-state-json-{}-{}",
        std::process::id(),
        time_of_day_ms()
    ));
    std::fs::create_dir(&root).unwrap();
    let path = root.join("state.json");
    let plane = DurableControlPlane::open(&path, ControlPolicy::default()).unwrap();
    drop(plane);
    let mut value: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    value["topology"]["future_decision"] = serde_json::json!(7);
    let damaged = serde_json::to_vec(&value).unwrap();
    std::fs::write(&path, &damaged).unwrap();
    let error = DurableControlPlane::open_existing(&path, ControlPolicy::default())
        .err()
        .unwrap();
    assert!(error.contains("unknown field"), "{error}");
    assert_eq!(std::fs::read(&path).unwrap(), damaged);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn json_defaults_round_trip_and_unknown_nested_fields_refuse_without_rewrite() {
    assert_absent_fields_default_and_round_trip();
    assert_unknown_fields_are_refused_at_every_level();
    let mut missing = serde_json::to_value(complete_state()).unwrap();
    missing.as_object_mut().unwrap().remove("revision");
    assert!(serde_json::from_value::<StoredState>(missing)
        .unwrap_err()
        .to_string()
        .contains("missing field"));
    assert_damaged_state_is_refused_without_rewrite();
}

#[test]
fn json_duplicate_maps_and_sets_are_refused_instead_of_normalized() {
    let state = complete_state();
    let mut node = state.nodes.values().next().unwrap().clone();
    node.node_id = "n".into();
    let node = serde_json::to_string(&node).unwrap();
    let mut replica = state.replicas.values().next().unwrap().clone();
    replica.shard_id = "s".into();
    replica.node_id = "n".into();
    let replica = serde_json::to_string(&replica).unwrap();
    let prefix = r#""format":1,"state_id":"a","revision":1,"next_token":2,"next_action":10,"topology":{"generation":0,"routes":[]},"history":[]"#;
    let cases = [
        (
            "node",
            format!(
                "{{{prefix},\"nodes\":{{\"n\":{node},\"n\":{node}}},\"replicas\":{{}},\"actions\":[]}}"
            ),
        ),
        (
            "replica",
            format!(
                "{{{prefix},\"nodes\":{{}},\"replicas\":{{\"s\\u0000n\":{replica},\"s\\u0000n\":{replica}}},\"actions\":[]}}"
            ),
        ),
        (
            "completed action",
            format!(
                "{{{prefix},\"nodes\":{{}},\"replicas\":{{}},\"actions\":[],\"completed_actions\":[3,3]}}"
            ),
        ),
    ];
    for (name, json) in cases {
        let error = serde_json::from_str::<StoredState>(&json).unwrap_err();
        assert!(error.to_string().contains("duplicate"), "{name}: {error}");
    }
}

/// A state file written before state ids opens nowhere: a new id would make
/// every node follow an old backup as a newer state. The refusal names the
/// file and the way out. A plane that makes a new state draws an id, and one
/// that opens it again keeps that id.
#[test]
fn a_state_file_without_an_id_is_refused_by_name() {
    let dir = std::env::temp_dir().join(format!("control-state-id-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("control.json");
    let made = DurableControlPlane::open(&path, ControlPolicy::default()).unwrap();
    let id = made.state.lock().unwrap().state_id.clone();
    assert_eq!(id.len(), 32, "{id}");
    drop(made);
    let again = DurableControlPlane::open(&path, ControlPolicy::default()).unwrap();
    assert_eq!(again.state.lock().unwrap().state_id, id);
    drop(again);
    let mut value: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    value.as_object_mut().unwrap().remove("state_id");
    std::fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
    let error = DurableControlPlane::open(&path, ControlPolicy::default())
        .err()
        .unwrap();
    assert!(error.contains(&path.display().to_string()), "{error}");
    assert!(
        error.contains("names no state_id") && error.contains("add \"state_id\""),
        "{error}"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

/// An empty `state_id` names no control state either: every plan of it would
/// look like the plans of any other such file.
#[test]
fn a_state_file_with_an_empty_id_is_refused_by_name() {
    let dir = std::env::temp_dir().join(format!("control-state-empty-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("control.json");
    drop(DurableControlPlane::open(&path, ControlPolicy::default()).unwrap());
    let mut value: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    value["state_id"] = serde_json::Value::String(String::new());
    std::fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
    let error = DurableControlPlane::open(&path, ControlPolicy::default())
        .err()
        .unwrap();
    assert!(error.contains("names no state_id"), "{error}");
    std::fs::remove_dir_all(&dir).unwrap();
}
