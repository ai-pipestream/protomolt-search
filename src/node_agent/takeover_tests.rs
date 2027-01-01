//! A takeover beside other work of the node: an image swapped in, a question to
//! the old primary, and a former primary that follows again. Written by the
//! second review of the role design; each fails with the check it names taken out.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::closed_tests::over;
use super::lead_tests::two_copies;
use super::moves_tests::{lose, on_record_as_primary, Move, Writes};
use super::split::retry_tests::{add_rows, agent_with};
use super::{host::node_health, NodeAgent, PlacedShard, TestPoint};
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::install_snapshot_from_request::Source;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{
    DeleteDocumentsRequest, FlushRequest, GetDocumentsRequest, PlacementAction,
    PlacementActionKind, ShardReplicaRole,
};

/// The texts of the first rows of the shard at `addr`.
pub(super) async fn texts_at(addr: &str) -> Vec<String> {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let request = GetDocumentsRequest {
        doc_ids: (0..40).collect(),
        ..Default::default()
    };
    let found = client.get_documents(request).await.unwrap().into_inner();
    found.documents.into_iter().map(|it| it.text).collect()
}

/// Seal the rows of the shard at `addr`. A start of a test stops a shard as a crash
/// does, which keeps no others.
pub(super) async fn seal_at(addr: &str) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    client.flush(FlushRequest {}).await.unwrap();
}

/// A copy of `s0` from `a` to `c`, as the plane would send it.
fn copy_from_a() -> PlacementAction {
    PlacementAction {
        action_id: 999,
        shard_id: "s0".into(),
        kind: PlacementActionKind::CopyReplica as i32,
        target_node_id: "c".into(),
        source_node_id: "a".into(),
        ..Default::default()
    }
}

/// `c` is given a new image. Right after the swap, before that is written down,
/// the plane loses `a` and the lead loop opens `c`. With the image in, `c` is
/// not open for clients while its record says that it follows. Fails when
/// `take_image` writes "follows" without checking the turn of the image.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_opened_right_after_an_image_is_in_stays_on_record_as_leading() {
    let it = two_copies("after-the-swap").await;
    it.c.run_once().await.unwrap();
    // Not counted on here, so no plan is asked for before the swap.
    it.c.update_placed("s0", |placed| {
        placed.ready = false;
        placed.installed = false;
    })
    .unwrap();
    let plan = it.plan().await;
    let source = plan.replicas.iter().find(|it| it.node_id == "a");
    let source = source.unwrap().clone();
    let hook = Arc::downgrade(&it);
    it.c.set_at_point(
        TestPoint::AfterSwap,
        Arc::new(move || {
            let it = hook.upgrade().unwrap();
            Box::pin(async move {
                it.lose(&it.a).await;
                it.c.lead_once().await.unwrap();
            })
        }),
    );
    let node = it.c.served("s0").unwrap().node;
    let laid_in = it.c.take_image(&copy_from_a(), &source, &plan, &node).await;
    let took = it.takes_writes().await;
    let placed = it.c.placed("s0").unwrap();
    assert!(took, "c is the primary and takes no rows: {laid_in:?}");
    assert!(
        placed.leads,
        "open for clients, on record as following: {laid_in:?}"
    );
    assert!(
        !placed.goes_on_from("a"),
        "the log of a would go over rows of clients"
    );
    it.a.stop();
    it.ended();
}

/// A ready copy `s1` on `c`, next to `s0`.
fn second_shard() -> PlacedShard {
    PlacedShard {
        shard_id: "s1".into(),
        slot_offset: 1 << 30,
        hash_lo: 0,
        hash_hi: u64::MAX,
        ready: true,
        installed: true,
        ..Default::default()
    }
}

/// `c` has the primary copy of `s0` since `a` was lost in the middle of the
/// move, and asks `a`, which is back, whether it has a row that `c` lacks. The
/// answer takes 8 s. The plane makes `c` the primary of `s1` meanwhile, and
/// `s1` takes rows without waiting for it. Fails when the question is asked
/// under the role lock of `s0`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_about_one_shard_does_not_hold_up_the_opening_of_another() {
    let it = Move::to_come("two-shards", Writes::AsRouted, 1).await;
    it.c.set_before_complete(None);
    it.empty_a().await;
    it.c.run_once().await.unwrap();
    add_rows(&it.old_addr, &["only in a".into()]).await.unwrap();
    it.lose(&it.a).await;
    if it.primary().await != "c" {
        on_record_as_primary(&mut ClusterControlClient::new(it.plane.clone()), "s0", "c").await;
    }
    it.c.lead_once().await.unwrap();
    it.c.serve_placed(second_shard()).await.unwrap();
    it.a.register().await.unwrap();
    it.empty_a().await;
    // Until `a` is closed for the move and `c` asks it.
    let _ = it.a.run_once().await;
    let _ = it.a.report_all().await;
    let asked = Arc::new(AtomicBool::new(false));
    let role_free = Arc::new(AtomicBool::new(false));
    let (flag, free, agent) = (
        Arc::clone(&asked),
        Arc::clone(&role_free),
        Arc::downgrade(&it),
    );
    it.c.set_at_point(
        TestPoint::BeforeTheQuestion,
        Arc::new(move || {
            flag.store(true, Ordering::SeqCst);
            let it = agent.upgrade().unwrap();
            free.store(it.c.try_role_of("s0").is_some(), Ordering::SeqCst);
            Box::pin(tokio::time::sleep(Duration::from_secs(8)))
        }),
    );
    let round = tokio::spawn({
        let c = it.c.clone();
        async move { c.run_once().await }
    });
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(asked.load(Ordering::SeqCst), "c does not ask a");
    let free = role_free.load(Ordering::SeqCst);
    assert!(free, "c asks a while it holds the role of s0");
    let mut plan = it.plan().await;
    let copy = plan.replicas.iter().find(|it| it.node_id == "c");
    let mut copy = copy.unwrap().clone();
    copy.shard_id = "s1".into();
    copy.addr = it.c.shard_addr("s1").unwrap();
    copy.role = ShardReplicaRole::Primary as i32;
    plan.replicas.push(copy);
    let began = Instant::now();
    it.c.lead_by(&plan).await.unwrap();
    let took = began.elapsed();
    let _ = round.await.unwrap();
    assert!(it.c.placed("s1").unwrap().open);
    it.a.stop();
    it.ended();
    let most = Duration::from_secs(4);
    assert!(took < most, "s1 waited {took:?} for a question about s0");
}

/// `c` followed the log of `a`, took over, removed a row and took another. An
/// operator makes `a` the primary again, with that row in it, and `c` follows
/// with rows of its own and lacks one of `a`'s. When `a` is lost, the plane
/// does not make `c` the primary by itself. Fails when a former primary states
/// the cursor of its time as a copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_former_primary_does_not_state_the_place_of_its_time_as_a_copy() {
    let it = two_copies("old-cursor").await;
    it.lose(&it.a).await;
    it.c.run_once().await.unwrap();
    let c_addr = it.c.shard_addr("s0").unwrap();
    add_rows(&c_addr, &["by c".into()]).await.unwrap();
    let mut c = NodeServiceClient::connect(c_addr.clone()).await.unwrap();
    let gone = DeleteDocumentsRequest {
        doc_ids: vec![0],
        ..Default::default()
    };
    c.delete_documents(gone).await.unwrap();
    it.c.report_all().await.unwrap();
    it.lose(&it.c).await;
    it.a.register().await.unwrap();
    it.a.report_all().await.unwrap();
    on_record_as_primary(&mut it.control(), "s0", "a").await;
    it.c.register().await.unwrap();
    for _ in 0..3 {
        for node in [&it.a, &it.c] {
            let _ = node.run_once().await;
            let _ = node.report_all().await;
        }
    }
    let of_a = texts_at(&it.old_addr).await;
    it.lose(&it.a).await;
    let _ = it.c.report_all().await;
    let now = it.primary().await;
    let of_c = texts_at(&it.c.shard_addr("s0").unwrap()).await;
    let lacks: Vec<_> = of_a.iter().filter(|it| !of_c.contains(it)).collect();
    it.a.stop();
    it.ended();
    assert!(
        now != "c" || lacks.is_empty(),
        "c was made the primary by itself and lacks {lacks:?}"
    );
}

/// `a` is lost, and the plane has chosen one of its two copies, which has not heard of it.
/// The chosen one, and the other, which has every row too.
async fn with_a_chosen_copy(tag: &str) -> (Arc<Move>, NodeAgent, NodeAgent) {
    let it = Move::to_come(tag, Writes::AsRouted, 3).await;
    it.c.set_before_complete(None);
    it.a.report_all().await.unwrap();
    let dir = it.c.inner.config.data_dir.parent().unwrap().join("b");
    let b = agent_with(&dir, "b", "http://plane", Vec::new());
    let b = over(it.plane.clone(), b.inner.config.clone());
    b.register().await.unwrap();
    it.reconcile().await;
    for node in [&it.c, &b] {
        node.run_once().await.unwrap();
        assert!(node.placed("s0").unwrap().ready);
    }
    // Past the images of both, whose logs name the log of `a` up to there.
    add_rows(&it.old_addr, &["read by both".into()])
        .await
        .unwrap();
    for node in [&it.c, &b] {
        node.run_once().await.unwrap();
    }
    for node in [&it.a, &it.c, &b] {
        node.report_all().await.unwrap();
    }
    lose(&it.record_of_the_plane, &it.a, &[&it.c, &b]).await;
    it.reconcile().await;
    let c = it.c.clone();
    match it.primary().await.as_str() {
        "b" => (it, b, c),
        "c" => (it, c, b),
        other => panic!("{other:?} leads"),
    }
}

/// The plane orders an image of the chosen copy for the other one, which asks before the
/// chosen one leads. Nobody can say then what that one has, and the other stays ready: it
/// takes over when the chosen one is lost as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_asks_before_the_chosen_one_leads_can_still_take_over() {
    let (it, chosen, other) = with_a_chosen_copy("asks-early-and-leads").await;
    let refused = other.run_once().await.unwrap_err();
    assert!(refused.contains("the next round asks again"), "{refused}");
    assert!(!chosen.placed("s0").unwrap().leads);
    assert_eq!(other.placed("s0").unwrap().keeps_its_rows, "");
    other.report_all().await.unwrap();

    lose(&it.record_of_the_plane, &chosen, &[&other]).await;
    assert_eq!(it.primary().await, other.node_id());
    other.run_once().await.unwrap();
    assert!(other.placed("s0").unwrap().leads);
    let addr = other.shard_addr("s0").unwrap();
    add_rows(&addr, &["after both".into()]).await.unwrap();
    chosen.stop();
    other.stop();
    it.ended();
}

/// Once the chosen one leads, its log names the one that both followed, and the image goes in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_asked_too_early_gets_the_image_once_the_chosen_one_leads() {
    let (it, chosen, other) = with_a_chosen_copy("asks-early-and-follows").await;
    other.run_once().await.unwrap_err();
    chosen.run_once().await.unwrap();
    let addr = chosen.shard_addr("s0").unwrap();
    add_rows(&addr, &["on the chosen one".into()])
        .await
        .unwrap();
    other.run_once().await.unwrap();
    let texts = texts_at(&other.shard_addr("s0").unwrap()).await;
    assert!(texts.iter().any(|it| it.contains("on the chosen one")));
    chosen.stop();
    other.stop();
    it.ended();
}

/// The image is compared with the copy as well, after its source was. One that came from the
/// chosen one before that leads is turned down with no mark on the copy, and the same image
/// of a source that leads with the mark.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_image_from_before_the_chosen_one_leads_leaves_no_mark() {
    let (it, chosen, other) = with_a_chosen_copy("image-before-the-lead").await;
    let copies = it.plan().await.replicas;
    let mut of_chosen = copies
        .into_iter()
        .filter(|it| it.node_id == chosen.node_id());
    let record = of_chosen.next().unwrap();
    let node = other.served("s0").unwrap().node;
    let request = crate::pb::InstallSnapshotFromRequest {
        source: Some(Source::PeerAddr(record.addr.clone())),
        ..Default::default()
    };
    let mut live = node_health(&record.addr, other.keepalive()).await.unwrap();
    let image = node.stage_image(request).await.unwrap();
    assert_ne!(live.follow_turn, 0, "it leads already");
    for (leads, says) in [
        (false, "the next round asks again"),
        (true, "follows no copy of node"),
    ] {
        if leads {
            live.follow_turn = 0;
        }
        let refused = other.lacks_rows_of_image(&node, &image, &record, Some(&live));
        let refused = refused.await.unwrap_err();
        assert!(refused.contains(says), "{refused}");
        let marked = !other.placed("s0").unwrap().keeps_its_rows.is_empty();
        assert_eq!(marked, leads, "{refused}");
    }
    image.discard().await;
    chosen.stop();
    other.stop();
    it.ended();
}
