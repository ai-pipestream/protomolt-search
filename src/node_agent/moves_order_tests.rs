//! What two nodes do at the same time while a shard moves from one to the other.

use std::sync::atomic::Ordering;

use tonic::Code;

use super::moves::closes_for;
use super::moves_tests::{Move, Writes};
use super::split::retry_tests::{add_rows, ROWS};
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{CompactShardRequest, ReportShardRequest};

/// `c` is away for a moment, and `a` goes by the plan of then: it takes writes
/// again. By then `c` is back and has taken the shard over.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_that_has_moved_does_not_take_writes_again() {
    let it = Move::begun("late-plan", Writes::AsRouted).await;
    it.c.run_once().await.unwrap();
    it.a.run_once().await.unwrap();
    it.lose(&it.c).await;
    let late = it.plan().await;
    it.c.register().await.unwrap();
    it.c.set_before_complete(None);
    it.c.run_once().await.unwrap();
    assert_eq!(it.primary().await, "c");

    let _ = it.a.settle_moves(&late).await;
    add_rows(&it.old_addr, &["late".into()]).await.unwrap_err();
    it.a.run_once().await.unwrap();
    assert!(it.a.shard_ids().is_empty());
    assert_eq!(it.moved().await, *it.taken.lock().unwrap());
    it.ended();
}

/// `a` closes the shard and says so, but the plane does not hear of it yet. `c` is
/// away for a moment, and `a` takes writes again. What it said before must not let
/// `c` take over: each row would go with the old copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_report_does_not_end_the_move_of_a_shard_that_is_open_again() {
    let it = Move::begun("late-report", Writes::AsRouted).await;
    it.c.set_before_complete(None);
    it.c.run_once().await.unwrap();
    let plan = it.plan().await;
    let action = closes_for("a", "s0", &plan).unwrap().action_id;
    let shard = it.a.served("s0").unwrap();
    it.a.close(&shard, action).unwrap();
    let late = ReportShardRequest {
        number: it.a.turn().await.next_number(),
        node_id: "a".into(),
        lease_token: it.a.lease().unwrap().lease_token,
        replica: it.a.replica_state(&shard, &plan).await.unwrap(),
        collection: String::new(),
    };
    assert_eq!(late.replica.as_ref().unwrap().closed_for, action);
    // Its node removes it once nobody holds it.
    drop(shard);

    it.lose(&it.c).await;
    it.a.run_once().await.unwrap();
    assert!(it.takes_writes().await);
    it.c.register().await.unwrap();
    let mut control = it.control();
    let refused = control.report_shard(late).await.unwrap_err();
    assert_eq!(refused.code(), Code::Aborted, "{refused}");
    it.c.run_once().await.unwrap();
    assert_eq!(it.primary().await, "a");
    assert!(it.takes_writes().await);
    it.done().await;
    assert_eq!(it.moved().await, *it.taken.lock().unwrap());
    it.ended();
}

/// `c` had a copy before, which lacks the last row. It is the one that takes over,
/// and it gets that row and no other image.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_emptied_node_gives_its_last_rows_to_the_copy_that_is_there() {
    let it = Move::to_come("emptied", Writes::AsRouted, 2).await;
    it.c.set_before_complete(None);
    it.a.report_all().await.unwrap();
    it.c.run_once().await.unwrap();
    assert_eq!(it.plan().await.actions, []);
    let before = it.moved().await.len();
    it.write().await;
    assert_eq!(it.moved().await.len(), before);
    it.empty_a().await;
    assert_eq!(it.primary().await, "a");
    it.done().await;
    assert_eq!(it.primary().await, "c");
    let taken = it.taken.lock().unwrap().clone();
    assert!(taken.len() > before);
    assert_eq!(it.moved().await, taken);
    assert_eq!(it.c.stats().installs.load(Ordering::Relaxed), 1);
    it.ended();
}

/// Someone compacts the shard between the copy and the last rows, so its log
/// starts anew.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_that_is_compacted_moves_all_the_same() {
    let it = Move::begun("compacted", Writes::AsRouted).await;
    it.write().await;
    it.c.run_once().await.unwrap();
    let mut client = NodeServiceClient::connect(it.old_addr.clone())
        .await
        .unwrap();
    let compacted = client.compact_shard(CompactShardRequest::default()).await;
    compacted.unwrap();
    it.done().await;
    // The compaction has put them in another order.
    let mut written = it.taken.lock().unwrap().clone();
    written.extend((0..ROWS).map(|nth| format!("document {nth} of the cases")));
    let mut moved = it.texts_of_c().await;
    written.sort();
    moved.sort();
    assert_eq!(moved, written);
    it.ended();
}
