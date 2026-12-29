//! A control plane restored from an older backup orders what was undone since.
//! A node carries out no action of a plan that may not decide the role of its
//! copy, so it does not remove the only copy of a shard.

use super::lead_tests::started_again;
use super::moves_tests::{Move, Writes};
use super::split::retry_tests::add_rows;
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
            backup = Some(it.clock.backup());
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
    it.clock.restore(&backup);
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
