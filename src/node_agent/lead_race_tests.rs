//! The lead loop and the worker decide the role of one copy. Neither may let
//! clients write to a copy that another node leads, take a row of a client
//! back, or leave a copy open for clients on record as following.

use std::sync::Arc;

use super::lead_tests::two_copies;
use super::moves_tests::{on_record_as_primary, Move, Writes};
use super::split::retry_tests::{add_rows, ROWS};
use super::NodeAgent;
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::DeleteDocumentsRequest;

const FOLLOWS: &str = "another node has the primary copy of the shard";

/// Whether a client with an old route can write a row to the shard at `agent`.
async fn takes_a_row(agent: &NodeAgent) -> bool {
    let addr = agent.shard_addr("s0").unwrap();
    match add_rows(&addr, &["by an old route".into()]).await {
        Ok(()) => true,
        Err(status) => {
            assert!(status.message().contains(FOLLOWS), "{status}");
            false
        }
    }
}

/// The plane loses `from` and has `to` as the primary of `s0`.
async fn move_primary(it: &Move, from: &NodeAgent, to: &str) {
    it.lose(from).await;
    if it.primary().await != to {
        on_record_as_primary(&mut ClusterControlClient::new(it.plane.clone()), "s0", to).await;
    }
    assert_eq!(it.primary().await, to);
}

/// `c` is made the primary, then a copy again, before it acts on either. Its
/// worker settles by the newest plan and finds nothing to change. A lead loop
/// with the plan in between does not open `c` beside the primary `a`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plan_older_than_an_unchanged_role_does_not_open_a_copy() {
    let it = two_copies("race-unchanged").await;
    move_primary(&it, &it.a, "c").await;
    let between = it.plan().await;
    assert!(it.c.is_primary_of("s0", &between));
    it.a.register().await.unwrap();
    it.a.report_all().await.unwrap();
    move_primary(&it, &it.c, "a").await;
    it.c.register().await.unwrap();
    let now = it.plan().await;
    assert!(between.control_revision < now.control_revision);
    it.c.settle_moves(&now).await.unwrap();
    assert!(!takes_a_row(&it.c).await, "c follows by the newest plan");
    it.c.lead_by(&between).await.unwrap();
    assert!(!takes_a_row(&it.c).await, "both nodes take writes");
    it.a.stop();
    it.ended();
}

/// `a` has a row, and in one case its removal too, that `c` lacks, and the plane
/// loses `a` while `c` can still read its log. `c` is promoted and opened while
/// its worker is in that read, and a client writes to it. That row stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_the_old_primary_still_sends_does_not_take_a_row_of_the_new_one() {
    for removes in [false, true] {
        let it = Move::to_come(&format!("race-late-log-{removes}"), Writes::AsRouted, 2).await;
        it.a.report_all().await.unwrap();
        let hook = Arc::downgrade(&it);
        it.c.set_before_complete(Some(Arc::new(move || {
            let it = hook.upgrade().unwrap();
            Box::pin(async move { late_rows_of_a(&it, removes).await })
        })));
        let _ = it.c.run_once().await;
        let _ = it.c.run_once().await;
        let texts = it.texts_of_c().await.split_off(ROWS as usize);
        let taken = it.taken.lock().unwrap().clone();
        assert!(!taken.is_empty(), "a client wrote to c");
        for text in &taken {
            assert!(
                texts.contains(text),
                "{text:?}, written to c as primary, is gone"
            );
        }
        it.a.stop();
        it.ended();
    }
}

/// The first time it runs: `a` takes a row, and removes it when `removes`;
/// the plane loses `a`; the lead loop opens `c`, and a client writes there.
async fn late_rows_of_a(it: &Move, removes: bool) {
    if it.primary().await == "c" {
        return;
    }
    add_rows(&it.old_addr, &["only in a".into()]).await.unwrap();
    if removes {
        let mut a = NodeServiceClient::connect(it.old_addr.clone())
            .await
            .unwrap();
        let removal = DeleteDocumentsRequest {
            doc_ids: vec![ROWS],
            ..Default::default()
        };
        a.delete_documents(removal).await.unwrap();
    }
    it.lose(&it.a).await;
    assert_eq!(it.primary().await, "c");
    it.c.lead_once().await.unwrap();
    assert!(it.takes_writes().await, "c is open");
}

/// `c` is laid a new image in. Before the swap the plane loses `a`, and the
/// lead loop opens `c`. Once the image is in, `c` is not open for clients while
/// its record says that it follows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_opened_while_an_image_is_laid_in_is_on_record_as_leading() {
    let it = two_copies("race-image").await;
    it.c.run_once().await.unwrap();
    // Not counted on here, so no plan is asked before the swap.
    it.c.update_placed("s0", |placed| {
        placed.ready = false;
        placed.installed = false;
    })
    .unwrap();
    let plan = it.plan().await;
    let source = plan
        .replicas
        .iter()
        .find(|it| it.node_id == "a")
        .unwrap()
        .clone();
    let action = crate::pb::PlacementAction {
        action_id: 999,
        shard_id: "s0".into(),
        kind: crate::pb::PlacementActionKind::CopyReplica as i32,
        target_node_id: "c".into(),
        source_node_id: "a".into(),
        ..Default::default()
    };
    let hook = Arc::downgrade(&it);
    it.c.set_before_install(Some(Arc::new(move || {
        let it = hook.upgrade().unwrap();
        Box::pin(async move {
            it.lose(&it.a).await;
            it.c.lead_once().await.unwrap();
        })
    })));
    let node = it.c.served("s0").unwrap().node;
    let laid_in = it.c.take_image(&action, &source, &plan, &node).await;
    it.c.set_before_install(None);
    let took = it.takes_writes().await;
    let leads = it.c.placed("s0").unwrap().leads;
    assert!(
        !took || leads,
        "open for clients, on record as following: {laid_in:?}"
    );
    it.a.stop();
    it.ended();
}
