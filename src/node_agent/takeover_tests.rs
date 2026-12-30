//! A takeover beside other work of the node: an image swapped in, a question to
//! the old primary, and a former primary that follows again. Written by the
//! second review of the role design; each fails with the check it names taken out.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::lead_tests::two_copies;
use super::moves_tests::{on_record_as_primary, Move, Writes};
use super::split::retry_tests::add_rows;
use super::{PlacedShard, TestPoint};
use crate::pb::cluster_control_client::ClusterControlClient;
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
