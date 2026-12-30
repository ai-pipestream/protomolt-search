//! A control plane restored from an older backup orders what was undone since.
//! A node carries out no action of a plan that may not decide the role of its
//! copy, so it does not remove the only copy of a shard.

use super::lead_tests::{started_again, two_copies};
use super::moves_tests::{Move, Writes};
use super::split::retry_tests::add_rows;
use super::takeover_tests::texts_at;
use crate::pb::PlacementActionKind;

/// `s0` moves from `a` to `c`, and the plane is backed up while it lists the
/// removal of the old copy on `a`. The shard moves back to `a`, which takes a
/// row, and the backup is restored. `a` keeps `s0`.
async fn a_restored_plane_does_not_remove_the_only_copy(restarts: bool) {
    let it = Move::to_come(&format!("restored-{restarts}"), Writes::AsRouted, 1).await;
    it.c.set_before_complete(None);
    it.empty_a().await;
    let removes_a = |kind, target: &str| kind == PlacementActionKind::DropReplica && target == "a";
    let mut backup = None;
    for _ in 0..6 {
        let _ = it.c.run_once().await;
        let plan = it.plan().await;
        if plan
            .actions
            .iter()
            .any(|x| removes_a(x.kind(), &x.target_node_id))
        {
            backup = Some(it.record_of_the_plane.backup());
            break;
        }
        let _ = it.a.run_once().await;
    }
    let backup = backup.expect("a removal in the plan");
    for _ in 0..3 {
        let _ = it.a.run_once().await;
    }
    // Back to `a`.
    it.a.register().await.unwrap();
    it.empty(&it.c).await;
    for _ in 0..8 {
        let _ = it.a.run_once().await;
        let _ = it.c.run_once().await;
    }
    assert_eq!(it.a.shard_ids(), ["s0"], "the shard is back on a");
    assert!(it.c.shard_ids().is_empty(), "c removed its copy");
    let addr = it.a.shard_addr("s0").unwrap();
    add_rows(&addr, &["the last row".into()]).await.unwrap();
    it.record_of_the_plane.restore(&backup);
    let a = match restarts {
        true => started_again(&it, &it.a).await,
        false => it.a.clone(),
    };
    for round in 0..3 {
        let _ = a.register().await;
        let _ = a.report_all().await;
        let _ = a.lead_once().await;
        let _ = a.run_once().await;
        let has = a.shard_ids();
        assert_eq!(has, ["s0"], "round {round}: a removed the only copy of s0");
    }
    a.stop();
    it.ended();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_plane_does_not_remove_the_only_copy_of_a_running_agent() {
    a_restored_plane_does_not_remove_the_only_copy(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_plane_does_not_remove_the_only_copy_of_an_agent_started_again() {
    a_restored_plane_does_not_remove_the_only_copy(true).await;
}

/// The state of `backup` with a split of `s0` on `node_id` queued.
fn with_a_split(backup: &str, node_id: &str) -> String {
    let mut state: serde_json::Value = serde_json::from_str(backup).unwrap();
    let id = state["next_action"].as_u64().unwrap();
    state["next_action"] = (id + 1).into();
    let mebi = 1_u64 << 20;
    let split = serde_json::json!({
        "action_id": id,
        "kind": PlacementActionKind::SplitShard as i32,
        "shard_id": "s0",
        "peer_shard_id": "",
        "source_node_id": node_id,
        "target_node_id": node_id,
        "source_generation": 0,
        "target_generation": 1,
        "hash_lo": 0,
        "hash_hi": u64::MAX,
        "reason": "the shard is large",
        "child_slot_ranges": [[mebi, 2 * mebi], [2 * mebi, 3 * mebi]],
    });
    state["actions"].as_array_mut().unwrap().push(split);
    state.to_string()
}

/// The plane is backed up while `a` is the primary and is to split the shard.
/// `c` takes over from `a`, takes a row, and `a` follows it. The backup is
/// restored. `a` does not split its copy: the parts would lack the row of `c`,
/// and searches would go to them. Fails when `carry_out` starts the action of a
/// plan that is not admitted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_plane_does_not_split_a_copy_that_was_the_primary() {
    let it = two_copies("restored-split").await;
    it.a.run_once().await.unwrap();
    let backup = with_a_split(&it.record_of_the_plane.backup(), "a");
    it.lose(&it.a).await;
    it.c.run_once().await.unwrap();
    let addr = it.c.shard_addr("s0").unwrap();
    add_rows(&addr, &["only in c".into()]).await.unwrap();
    it.a.register().await.unwrap();
    // The backup is as old as these: its plans stay behind those seen here.
    for _ in 0..40 {
        it.a.report_all().await.unwrap();
        it.c.report_all().await.unwrap();
    }
    for node in [&it.a, &it.c] {
        node.run_once().await.unwrap();
    }
    it.record_of_the_plane.restore(&backup);
    for round in 0..3 {
        for node in [&it.a, &it.c] {
            let _ = node.register().await;
            let _ = node.report_all().await;
            let _ = node.lead_once().await;
            let _ = node.run_once().await;
        }
        let has = it.a.shard_ids();
        assert_eq!(has, ["s0"], "round {round}: a split its old copy");
    }
    // The restored plane names `a`, which follows `c`. So neither takes a row that
    // the other would miss, and `c` keeps the ones it has.
    for (node, reason) in [(&it.a, "another node"), (&it.c, "does not name this node")] {
        let addr = node.shard_addr("s0").unwrap();
        let late = add_rows(&addr, &["later".into()]).await.unwrap_err();
        assert!(late.message().contains(reason), "{late}");
    }
    let kept = texts_at(&addr).await;
    assert!(kept.iter().any(|it| it.contains("only in c")), "{kept:?}");
    it.a.stop();
    it.ended();
}
