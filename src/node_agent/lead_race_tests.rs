//! The lead loop and the worker decide the role of one copy. Neither may let
//! clients write to a copy that another node leads, take a row of a client
//! back, or leave a copy open for clients on record as following.

use std::sync::Arc;

use super::lead_tests::{started_again, two_copies};
use super::moves_tests::{on_record_as_primary, Move, Writes};
use super::split::retry_tests::{add_rows, keyed, DIM, ROWS};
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

/// What `a` does between the round that `c` applies and its loss. It takes no more
/// writes after that.
enum Then {
    Nothing,
    /// It goes on to the same counts in another log.
    Compacts,
    /// It removes its first row.
    Removes,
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

/// An operator has a copy lead that keeps its rows, while an image that it takes after all
/// is on its way. The copy turns the image down, has its rows on record again and is ready.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_is_forced_before_its_image_goes_in_is_ready() {
    let it = Arc::new(two_copies("forced-before-the-image").await);
    let marked = it.c.update_placed("s0", |placed| {
        placed.keeps_its_rows = "its log is apart from the source's".into();
        placed.ready = false;
    });
    marked.unwrap();
    it.c.report_all().await.unwrap();
    let plan = it.plan().await;
    let action = it.record_of_the_plane.order_copy("s0", "c");
    let mut copies = plan.replicas.iter();
    let source = copies.find(|it| it.node_id == "a").unwrap().clone();
    let hook = Arc::downgrade(&it);
    it.c.set_before_install(Some(Arc::new(move || {
        let it = hook.upgrade().unwrap();
        Box::pin(async move {
            it.lose(&it.a).await;
            super::lost_rows_tests::force(&it.plane, "c").await;
            it.c.lead_once().await.unwrap();
        })
    })));
    let node = it.c.served("s0").unwrap().node;
    let laid_in = it.c.take_image(&action, &source, &plan, &node).await;
    it.c.set_before_install(None);
    laid_in.expect_err("the image went over the primary");
    it.c.lead_once().await.unwrap();
    let placed = it.c.placed("s0").unwrap();
    assert!(
        placed.leads && placed.installed && placed.ready,
        "{placed:?}"
    );
    it.a.stop();
    it.ended();
}

/// The two answers of point 3 the other way round: the lead loop opens `c` by
/// the newer plan, and the worker's older answer comes after that. It does not
/// let `c` follow `a` again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_older_plan_that_comes_after_the_opening_does_not_close_the_copy() {
    let it = two_copies("race-swapped").await;
    let older = it.plan().await;
    move_primary(&it, &it.a, "c").await;
    let newer = it.plan().await;
    assert!(older.control_revision < newer.control_revision);
    it.c.lead_by(&newer).await.unwrap();
    it.c.renew().await.unwrap();
    assert!(takes_a_row(&it.c).await, "c leads");
    it.c.settle_moves(&older).await.unwrap();
    assert!(takes_a_row(&it.c).await, "an older answer closed c");
    it.a.stop();
    it.ended();
}

/// The primary's node stops while a row of a client waits for its vector. Its
/// log keeps the row, which comes back into the shard as it starts again, and
/// the primary takes rows of clients once it leads: the vector of that row too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_primary_brings_its_own_rows_back_and_leads_again() {
    let it = two_copies("race-kept-rows").await;
    let key = [b"kept in the log".to_vec()];
    let document = crate::pb::AddDocumentsRequest {
        text: "document kept in the log".into(),
        analysis: Some(crate::analyzer::body_spec()),
        ..Default::default()
    };
    let mut client = NodeServiceClient::connect(it.old_addr.clone())
        .await
        .unwrap();
    client
        .add_documents(keyed(vec![document], &key))
        .await
        .unwrap();
    let last = it.a.served("s0").unwrap().node.flush_before_exit().await;
    assert_eq!(last.unsealed, 1, "the row stays in the log");
    let a = started_again(&it, &it.a).await;
    a.register().await.unwrap();
    a.lead_once().await.unwrap();
    let addr = a.shard_addr("s0").unwrap();
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let vector = crate::pb::AddVectorsRequest {
        vectors: crate::harness::unit_vectors(1, DIM, 7),
        dim: DIM as u32,
        embedding_model: crate::harness::TEST_MODEL.into(),
        ..Default::default()
    };
    let vector = crate::harness::beside(&client, keyed(vec![vector], &key)).await;
    client.add_vectors(vector).await.unwrap();
    let request = crate::pb::GetDocumentsRequest {
        doc_ids: vec![ROWS],
        ..Default::default()
    };
    let held = client.get_documents(request).await.unwrap().into_inner();
    let texts: Vec<String> = held.documents.into_iter().map(|it| it.text).collect();
    assert_eq!(texts, ["document kept in the log"]);
    assert!(takes_a_row(&a).await, "the primary takes rows again");
    a.stop();
    it.ended();
}

/// Point 9: a move, whose source is lost in the middle of the copy's round and
/// comes back. The copy is opened in between, and a client writes to it. Its row
/// stays, and the old copy is not given up for rows it may still have alone:
/// the round that was cut off left no cursor that says what it applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_source_lost_in_the_middle_of_a_round_keeps_its_copy_and_no_row_goes() {
    let it = Move::begun("race-source-back", Writes::AsRouted).await;
    it.a.report_all().await.unwrap();
    let hook = Arc::downgrade(&it);
    it.c.set_before_complete(Some(Arc::new(move || {
        let it = hook.upgrade().unwrap();
        Box::pin(async move { late_rows_of_a(&it, false).await })
    })));
    let _ = it.c.run_once().await;
    it.c.set_before_complete(None);
    it.a.register().await.unwrap();
    it.a.report_all().await.unwrap();
    for _ in 0..3 {
        let _ = it.c.run_once().await;
        let _ = it.a.run_once().await;
    }
    let texts = it.texts_of_c().await;
    for text in it.taken.lock().unwrap().iter() {
        assert!(
            texts.contains(text),
            "{text:?}, written to c as primary, is gone"
        );
    }
    assert!(it.a.shard_addr("s0").is_some(), "the old copy was given up");
    it.a.stop();
    it.ended();
}

/// Seed 21 of the random clusters: `c` has applied all of `a`'s rows when the
/// opening cuts its round off, before it moves its cursor. Its copy action ends
/// by itself all the same: `a` holds no more than `c` held when it opened.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_move_cut_off_by_the_opening_ends_by_itself() {
    let it = Move::to_come("race-cut-off", Writes::AsRouted, 2).await;
    it.a.report_all().await.unwrap();
    let hook = Arc::downgrade(&it);
    it.c.set_before_complete(Some(Arc::new(move || {
        let it = hook.upgrade().unwrap();
        Box::pin(async move { applied_and_cut_off(&it, Then::Nothing).await })
    })));
    let _ = it.c.run_once().await;
    it.c.set_before_complete(None);
    assert_eq!(it.primary().await, "c");
    it.a.register().await.unwrap();
    for _ in 0..3 {
        let _ = it.c.run_once().await;
    }
    let plan = it.plan().await;
    assert!(
        plan.actions.is_empty(),
        "the action does not end: {:?}",
        plan.actions
    );
    *it.tried.lock().unwrap() += 1;
    let texts = it.texts_of_c().await;
    assert_eq!(texts.last().map(String::as_str), Some("document only in a"));
    it.a.stop();
    it.ended();
}

/// The first time it runs: `a` takes a row, `c`'s catch-up applies it and moves
/// no cursor, `a` does what comes `then`, the plane loses `a`, and the lead loop opens
/// `c`.
async fn applied_and_cut_off(it: &Move, then: Then) {
    if it.primary().await == "c" {
        return;
    }
    add_rows(&it.old_addr, &["only in a".into()]).await.unwrap();
    let placed = it.c.placed("s0").unwrap();
    let cursor = crate::replication::ReplicaCursor {
        primary: it.old_addr.clone(),
        replica: it.c.shard_addr("s0").unwrap(),
        wal_generation: placed.cursor_generation,
        clock: placed.cursor_clock,
        log_id: placed.cursor_log,
        log_earlier: Vec::new(),
    };
    let turn = it.c.served("s0").unwrap().node.follow_turn();
    crate::replication::sync_once_within(&cursor, Default::default(), turn)
        .await
        .unwrap();
    match then {
        Then::Nothing => {}
        Then::Compacts => compact_to_the_same_counts(it).await,
        Then::Removes => remove_the_first_row(it).await,
    }
    it.lose(&it.a).await;
    assert_eq!(it.primary().await, "c");
    it.c.lead_once().await.unwrap();
}

/// The same cut after `a` has compacted and taken a row of a client: its three
/// counts are those that `c` held as it opened again, with rows that `c` lacks.
/// The compaction started another log, so the copy action does not give `a` up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_source_that_compacts_to_the_same_counts_is_not_given_up() {
    let it = Move::to_come("race-cut-compact", Writes::AsRouted, 2).await;
    it.a.report_all().await.unwrap();
    let hook = Arc::downgrade(&it);
    it.c.set_before_complete(Some(Arc::new(move || {
        let it = hook.upgrade().unwrap();
        Box::pin(async move { applied_and_cut_off(&it, Then::Compacts).await })
    })));
    let _ = it.c.run_once().await;
    it.c.set_before_complete(None);
    let held = it.c.placed("s0").unwrap().opened_with.unwrap();
    let source = super::host::node_health(&it.old_addr, Default::default())
        .await
        .unwrap();
    let counts = (
        source.num_vectors,
        source.document_slots,
        source.deleted_docs,
    );
    assert_eq!(
        counts,
        (held.vector_slots, held.document_slots, held.deleted)
    );
    assert_ne!(
        (source.wal_log_id, source.wal_generation),
        (held.log, held.generation)
    );
    it.a.register().await.unwrap();
    for _ in 0..3 {
        let _ = it.c.run_once().await;
    }
    assert!(
        !it.plan().await.actions.is_empty(),
        "a was given up with a row c lacks"
    );
    it.a.stop();
    it.ended();
}

/// The same cut after `a` has removed a row: the delete is the only record of
/// it that `c` lacks, so its counts differ in deleted rows alone. The copy
/// action does not give `a` up, and the delete with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_source_whose_only_extra_record_is_a_delete_is_not_given_up() {
    let it = Move::to_come("race-cut-delete", Writes::AsRouted, 2).await;
    it.a.report_all().await.unwrap();
    let hook = Arc::downgrade(&it);
    it.c.set_before_complete(Some(Arc::new(move || {
        let it = hook.upgrade().unwrap();
        Box::pin(async move { applied_and_cut_off(&it, Then::Removes).await })
    })));
    let _ = it.c.run_once().await;
    it.c.set_before_complete(None);
    it.a.register().await.unwrap();
    for _ in 0..3 {
        let _ = it.c.run_once().await;
    }
    assert!(
        !it.plan().await.actions.is_empty(),
        "a was given up with a delete that c lacks"
    );
    it.a.stop();
    it.ended();
}

async fn remove_the_first_row(it: &Move) {
    let mut client = NodeServiceClient::connect(it.old_addr.clone())
        .await
        .unwrap();
    let removal = DeleteDocumentsRequest {
        doc_ids: vec![0],
        ..Default::default()
    };
    client.delete_documents(removal).await.unwrap();
}

/// `a` removes its first row, compacts, and takes another from a client.
async fn compact_to_the_same_counts(it: &Move) {
    remove_the_first_row(it).await;
    let node = it.a.served("s0").unwrap().node;
    let compact = move || node.compact_shard(&Default::default());
    tokio::task::spawn_blocking(compact).await.unwrap().unwrap();
    add_rows(&it.old_addr, &["after the compaction".into()])
        .await
        .unwrap();
}

/// Someone decides the role of `s0` on `c`, which leads, for a long time: a
/// question to another node, say. The lead loop does not wait for it, so the
/// other shards of the node are opened meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_role_decided_elsewhere_does_not_hold_up_the_lead_loop() {
    let it = two_copies("race-busy-role").await;
    it.lose(&it.a).await;
    it.c.run_once().await.unwrap();
    assert!(takes_a_row(&it.c).await, "c leads");
    let held = it.c.role_of("s0").await;
    let pass = std::time::Duration::from_secs(2);
    let pass = tokio::time::timeout(pass, it.c.lead_once()).await;
    assert!(
        pass.is_ok(),
        "the lead loop waited for a role decided elsewhere"
    );
    pass.unwrap().unwrap();
    drop(held);
    it.a.stop();
    it.ended();
}
