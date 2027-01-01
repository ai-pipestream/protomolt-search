//! A shard made again under the name, range and first id of one that a split
//! replaced: the parts merged back. `c` has the only copy of the new shard, at
//! a generation above every copy of the first one, and the control state comes
//! back from between the split and the merge, where the first shard is noted
//! as replaced and the removal of its copy at `c` may still be listed. The
//! copy is not the replaced one: it stays, with its rows, and is not noted as
//! replaced. It takes no new ones: that state routes searches to the parts.
use super::lead_tests::{started_again, two_copies};
use super::replaced::REPLACED;
use super::split::retry_tests::add_rows;
use super::takeover_tests::{seal_at, texts_at};
use super::NodeAgent;
use crate::pb::PlacementActionKind;
use serde_json::{json, Value};

/// Takes `key` into `s0` at `agent`, or why not.
async fn take(agent: &NodeAgent, key: &str) -> Result<(), String> {
    let addr = agent.shard_addr("s0").ok_or("s0 is not served here")?;
    let added = add_rows(&addr, &[key.to_string()]).await;
    added.map_err(|it| it.message().to_string())
}

/// The state `then` as between the split and the merge: `s0` replaced at the
/// generation of `c`'s copy then, with the copies left behind at `left` (or
/// none), and the removal of `c`'s copy listed when `listed`.
fn between(then: &str, left: Option<u64>, listed: bool) -> String {
    let mut state: Value = serde_json::from_str(then).unwrap();
    let mut records = state["replicas"].as_object().unwrap().clone();
    let old = records
        .values()
        .find(|r| r["node_id"] == "c")
        .unwrap()
        .clone();
    let mut part = records
        .values()
        .find(|r| r["node_id"] == "a")
        .unwrap()
        .clone();
    let (mid, mebi) = (u64::MAX / 2, 1u64 << 20);
    records.clear();
    for (name, lo, hi, at) in [("s0-0", 0, mid, 1), ("s0-1", mid + 1, u64::MAX, 2)] {
        let fields = [
            ("shard_id", json!(name)),
            ("hash_lo", json!(lo)),
            ("hash_hi", json!(hi)),
        ];
        let ids = [
            ("slot_offset", json!(at * mebi)),
            ("slot_limit", json!((at + 1) * mebi)),
        ];
        for (key, value) in fields.into_iter().chain(ids) {
            part[key] = value;
        }
        part["role"] = json!("Primary");
        records.insert(format!("{name}\u{0}a"), part.clone());
    }
    let mut copies = Vec::new();
    if let Some(generation) = left {
        let mut copy = old.clone();
        copy["generation"] = json!(generation);
        copies.push(copy);
    }
    let id = state["next_action"].as_u64().unwrap();
    state["next_action"] = json!(id + 1);
    state["replicas"] = Value::Object(records);
    state["replaced"] = json!([{"shard_id": "s0", "generation": old["generation"], "hash_lo": 0,
        "hash_hi": u64::MAX, "slot_offset": old["slot_offset"], "copies": copies}]);
    let removal = json!({"action_id": id, "kind": PlacementActionKind::DropReplica as i32,
        "shard_id": "s0", "peer_shard_id": "", "peer_source_generation": 0, "source_node_id": "c",
        "target_node_id": "c", "source_generation": old["generation"],
        "target_generation": old["generation"], "hash_lo": 0, "hash_hi": u64::MAX,
        "reason": "a split or a merge has replaced the shard", "child_slot_ranges": []});
    state["actions"] = json!(if listed { vec![removal] } else { Vec::new() });
    state.to_string()
}

/// `c` leads the merged shard at `merged`; the state comes back from between.
async fn merged_under_the_old_name(tag: &str, left: Option<u64>, listed: bool, merged: u64) {
    let it = two_copies(tag).await;
    it.lose(&it.a).await;
    it.c.run_once().await.unwrap();
    // Before `c` writes: the first write tells the plane of the merged generation.
    let then = it.record_of_the_plane.backup();
    let at_merged = |placed: &mut super::state::PlacedShard| {
        placed.source_generation = merged;
        placed.generation_before = None;
    };
    it.c.update_placed("s0", at_merged).unwrap();
    take(&it.c, "by c").await.unwrap();
    seal_at(&it.c.shard_addr("s0").unwrap()).await;
    it.record_of_the_plane
        .restore(&between(&then, left, listed));
    let c = started_again(&it, &it.c).await;
    for round in 0..3 {
        c.register().await.unwrap();
        let _ = c.lead_once().await;
        let _ = c.run_once().await;
        let why = take(&c, &format!("round {round}")).await.unwrap_err();
        assert!(!why.contains(REPLACED), "{tag}: {why}");
        assert!(!c.placed("s0").unwrap().replaced, "{tag}");
    }
    let had = texts_at(&c.shard_addr("s0").unwrap()).await;
    assert!(had.iter().any(|it| it.contains("by c")), "{tag}: {had:?}");
    c.stop();
    it.a.stop();
    it.ended();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_merged_under_the_old_name_stays_without_the_removal() {
    merged_under_the_old_name("merged-not-listed", None, false, 5).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_merged_under_the_old_name_stays_with_the_removal() {
    merged_under_the_old_name("merged-listed", None, true, 5).await;
}

/// The copy left behind stood at 5, far above its source: the split's outputs
/// were at 6, the merge's at 7.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_merged_above_a_high_copy_left_behind_stays() {
    merged_under_the_old_name("merged-high-copy", Some(5), true, 7).await;
}
