//! A shard that is to move while clients bring its rows in two calls, the
//! documents and then their vectors. No copy gets a row that lacks either, and
//! nobody could bring that to a shard that is closed.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tonic::{Code, Status};

use super::host::node_health;
use super::lead_tests::started_again;
use super::moves::MOVES;
use super::moves_tests::{Move, Writes};
use super::split::retry_tests::{add_documents_of, add_vectors_of, ROWS};
use crate::compaction::segment_staging_hook::{install_at, Point};
use crate::node::NodeServiceImpl;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{DeleteDocumentsRequest, FlushRequest, PlacementAction, PlacementActionKind};
use crate::write_outcome::has_stored_nothing;

/// A move whose target has asked `a` to close, and the document that comes to `a`
/// before that.
pub(super) async fn with_an_open_row(tag: &str) -> Arc<Move> {
    let it = Move::begun(tag, Writes::ToTheOldNode).await;
    it.c.set_before_complete(None);
    it.c.run_once().await.unwrap();
    assert!(!begins_long_actions(&it).await);
    add_a_document(&it, "first").await;
    it
}

pub(super) async fn client_at(addr: &str) -> NodeServiceClient<tonic::transport::Channel> {
    NodeServiceClient::connect(addr.to_string()).await.unwrap()
}

pub(super) async fn add_a_document(it: &Move, key: &str) {
    let added = add_documents_of(&it.old_addr, &[key.into()]).await;
    added.unwrap();
    *it.tried.lock().unwrap() += 1;
    it.taken.lock().unwrap().push(format!("document {key}"));
}

/// The copy of another shard, which can take long.
fn another_copy() -> PlacementAction {
    PlacementAction {
        kind: PlacementActionKind::CopyReplica as i32,
        shard_id: "s1".into(),
        ..Default::default()
    }
}

/// Whether both nodes would begin another copy now.
async fn begins_long_actions(it: &Move) -> bool {
    let (plan, long) = (it.plan().await, another_copy());
    let [a, c] = [&it.a, &it.c].map(|node| !node.waits_for_a_move(&long, &plan));
    assert_eq!(a, c);
    a
}

/// `a` refuses the call that would begin a row, and says that it can come again.
async fn assert_begins_no_row(it: &Move) {
    let refused = add_documents_of(&it.old_addr, &["too late".into()]).await;
    assert_can_be_sent_again(refused.unwrap_err());
    let old = NodeServiceClient::connect(it.old_addr.clone()).await;
    let mapped = old.unwrap().ingest_mapped(tokio_stream::empty()).await;
    let refused = mapped.unwrap_err();
    assert!(has_stored_nothing(&refused), "{refused:?}");
    assert_can_be_sent_again(refused);
}

fn assert_can_be_sent_again(refused: Status) {
    assert_eq!(refused.code(), Code::Unavailable, "{refused}");
    for said in [MOVES, "Nothing of this call was stored"] {
        assert!(refused.message().contains(said), "{refused}");
    }
}

/// `c` has every row of the client, by one image, and `a` none.
async fn assert_moved(it: &Move) {
    it.done().await;
    assert_eq!(it.moved().await, *it.taken.lock().unwrap());
    assert_eq!(it.c.stats().installs.load(Ordering::Relaxed), 1);
    it.ended();
}

/// The shard takes the vector and nothing else, and closes with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_that_is_to_close_still_takes_the_vector_of_its_last_document() {
    let it = with_an_open_row("vector-in-time").await;
    it.a.run_once().await.unwrap();
    assert_begins_no_row(&it).await;
    assert_eq!(it.plan().await.replicas[0].closed_for, 0);
    let vector = add_vectors_of(&it.old_addr, &["first".into()]).await;
    vector.unwrap();
    assert_begins_no_row(&it).await;
    it.a.run_once().await.unwrap();
    let plan = it.plan().await;
    assert_eq!(plan.replicas[0].closed_for, plan.actions[0].action_id);
    assert_begins_no_row(&it).await;
    assert_moved(&it).await;
}

/// Clients make rows whole, and at each look another one is open. The new node asks for
/// the last rows all the same. It is not ready, because it lacks that one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_moves_although_a_row_is_open_at_each_look() {
    let it = Move::begun("open-at-each-look", Writes::ToTheOldNode).await;
    it.c.set_before_complete(None);
    add_a_document(&it, "first").await;
    let waits = it.c.run_once().await.unwrap_err();
    assert!(waits.contains("has no vector yet (row"), "{waits}");
    add_vectors_of(&it.old_addr, &["first".into()])
        .await
        .unwrap();
    add_a_document(&it, "second").await;
    it.c.run_once().await.unwrap();
    let copy = it.c.placed("s0").unwrap();
    let action = it.plan().await.actions[0].action_id;
    assert_eq!((copy.asks_to_close_for, copy.ready), (action, false));
    it.a.run_once().await.unwrap();
    assert_begins_no_row(&it).await;
    add_vectors_of(&it.old_addr, &["second".into()])
        .await
        .unwrap();
    it.a.run_once().await.unwrap();
    assert_moved(&it).await;
}

/// The vector doesn't come for a round, and may never. Clients begin rows again, the
/// nodes do other work, and the move keeps its number and its image. It goes on with
/// the vectors, or once somebody deletes the documents.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_whose_last_vector_does_not_come_opens_again() {
    for are_deleted in [false, true] {
        let it = with_an_open_row(&format!("vector-late-{are_deleted}")).await;
        let action = it.plan().await.actions[0].action_id;
        it.a.run_once().await.unwrap();
        assert_begins_no_row(&it).await;
        let given_up = it.a.run_once().await.unwrap_err();
        assert!(given_up.contains("takes new rows again"), "{given_up}");
        add_a_document(&it, "second").await;
        for _ in 0..3 {
            let waits = it.c.run_once().await.unwrap_err();
            assert!(waits.contains("has no vector yet (row"), "{waits}");
            assert!(begins_long_actions(&it).await);
            it.a.run_once().await.unwrap();
            assert_eq!(it.a.served("s0").unwrap().node.ingest_fence(), None);
            assert_eq!(it.plan().await.actions[0].action_id, action);
        }
        if are_deleted {
            let mut client = client_at(&it.old_addr).await;
            let request = DeleteDocumentsRequest {
                doc_ids: vec![ROWS, ROWS + 1],
                ..Default::default()
            };
            client.delete_documents(request).await.unwrap();
            it.taken.lock().unwrap().clear();
        } else {
            let keys = ["first", "second"].map(String::from);
            add_vectors_of(&it.old_addr, &keys).await.unwrap();
        }
        assert_moved(&it).await;
    }
}

/// A segment without vectors follows rows that have theirs, as earlier versions could
/// leave it, and `c` cannot take the two in. It tries again and again, and the shard is open meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_opens_again_when_the_copy_cannot_take_the_last_rows() {
    let it = with_an_open_row("cannot-follow").await;
    let mut client = client_at(&it.old_addr).await;
    let vector = add_vectors_of(&it.old_addr, &["first".into()]).await;
    vector.unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    add_a_document(&it, "second").await;
    client.flush(FlushRequest {}).await.unwrap_err();
    let node = it.a.served("s0").unwrap().node;
    node.flush_index().unwrap();
    it.a.run_once().await.unwrap();
    assert_begins_no_row(&it).await;
    for nth in 0..3 {
        let fails = it.c.run_once().await.unwrap_err();
        assert!(fails.contains("documents and"), "{fails}");
        it.a.run_once().await.unwrap();
        add_a_document(&it, &format!("{nth} of the later ones")).await;
        assert!(begins_long_actions(&it).await);
    }
    it.a.stop();
    it.ended();
}

/// Another node has taken the shard over while `a` was away. A vector that came to `a`
/// after that would be in no other copy, also when a row waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_that_was_taken_over_gets_nothing_for_its_open_row() {
    let it = with_an_open_row("taken-over").await;
    let node = it.a.served("s0").unwrap().node;
    assert!(node.open_rows().is_some());
    node.close_for_a_move(MOVES);
    let refused = add_vectors_of(&it.old_addr, &["first".into()]).await;
    assert_can_be_sent_again(refused.unwrap_err());
    it.ended();
}

/// `a` starts again as its shard is to close. The rows that its log kept are on their
/// way back, and its health names no open row before all are. The shard closes only
/// when they are back and the client has brought the last vector.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_that_has_just_started_waits_for_the_rows_of_its_log() {
    let it = Move::begun("just-started", Writes::ToTheOldNode).await;
    it.c.set_before_complete(None);
    it.c.run_once().await.unwrap();
    for key in ["whole", "open"] {
        add_a_document(&it, key).await;
    }
    add_vectors_of(&it.old_addr, &["whole".into()])
        .await
        .unwrap();
    let node = it.a.served("s0").unwrap().node;
    let index_path = node.config().index_path.clone().unwrap();
    let full = |_: &NodeServiceImpl| Err("no space left".into());
    install_at(Point::FlushSynced, index_path.clone(), full);
    assert_eq!(node.flush_before_exit().await.kept, Ok(()));
    drop(node);
    let (goes_on, waits) = std::sync::mpsc::channel::<()>();
    let (are_back, mut documents) = tokio::sync::mpsc::unbounded_channel();
    install_at(Point::DocumentsBack, index_path, move |_| {
        are_back.send(()).unwrap();
        let _ = waits.recv();
        Ok(())
    });

    let a = started_again(&it, &it.a).await;
    documents.recv().await.unwrap();
    a.register().await.unwrap();
    a.report_all().await.unwrap();
    // A node that registers is not to be emptied any more.
    it.empty(&a).await;
    let addr = a.shard_addr("s0").unwrap();
    assert_eq!(
        node_health(&addr, Default::default())
            .await
            .unwrap()
            .open_rows,
        None
    );
    assert!(a.served("s0").unwrap().node.open_rows().is_some());
    let on_their_way = "its rows are on their way back from its log";
    for _ in 0..2 {
        let told = a.run_once().await;
        let is_told = told.is_err_and(|told| told.contains(on_their_way));
        assert!(is_told, "{:?}", it.plan().await);
        let _ = it.c.run_once().await;
        assert_eq!(it.plan().await.replicas[0].closed_for, 0);
    }
    drop(goes_on);
    while (a.run_once().await).is_err_and(|told| told.contains(on_their_way)) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(it.plan().await.replicas[0].closed_for, 0);
    add_vectors_of(&addr, &["open".into()]).await.unwrap();
    for _ in 0..8 {
        let _ = it.c.run_once().await;
        let _ = a.run_once().await;
    }
    assert!(a.shard_ids().is_empty(), "{:?}", it.plan().await);
    assert_eq!(it.moved().await, *it.taken.lock().unwrap());
    it.ended();
}

/// The new node has stopped asking by the time the old one gets to its next action,
/// and nobody looks after the rows while that takes long.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_takes_new_rows_while_its_node_is_busy() {
    let it = with_an_open_row("busy").await;
    it.a.run_once().await.unwrap();
    it.c.run_once().await.unwrap_err();
    assert_begins_no_row(&it).await;
    let plan = it.plan().await;
    it.a.carry_out(&another_copy(), &plan).await.unwrap_err();
    add_a_document(&it, "second").await;
}

/// The new node is lost, or the plane is away, while the old one waits for a vector.
/// The plane never heard that it did, so it takes new rows at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_that_was_about_to_close_opens_without_the_new_node_or_the_plane() {
    for is_lost in [true, false] {
        let it = with_an_open_row(&format!("about-to-close-{is_lost}")).await;
        it.a.run_once().await.unwrap();
        assert_begins_no_row(&it).await;
        if is_lost {
            it.lose(&it.c).await;
            it.a.run_once().await.unwrap();
        } else {
            it.a.inner.control.lock().unwrap().take();
            it.a.run_once().await.unwrap_err();
        }
        add_a_document(&it, "second").await;
        it.a.stop();
        it.ended();
    }
}

/// A client that never pauses.
struct Steady {
    it: Arc<Move>,
    /// How many documents it brings before their vectors.
    batch: usize,
    calls: AtomicU64,
    /// How many rows it has made whole.
    rows: AtomicU64,
    is_done: AtomicBool,
}

/// It writes until it is told to stop. Returns the texts of its rows.
async fn write(client: Arc<Steady>) -> Vec<String> {
    let (it, batch) = (&client.it, client.batch);
    let ended = || client.calls.fetch_add(1, Ordering::Relaxed);
    let mut texts = Vec::new();
    while !client.is_done.load(Ordering::Relaxed) {
        let first = texts.len();
        let keys: Vec<_> = (first..first + batch)
            .map(|row| format!("{row} of the later cases"))
            .collect();
        let addr = it.plan().await.topology[0].addr.clone();
        let added = add_documents_of(&addr, &keys).await;
        ended();
        if let Err(refused) = added {
            // The new primary takes them when its node has seen that it leads.
            let is_new = refused
                .message()
                .contains("another node has the primary copy");
            let is_closed = refused.code() == Code::Unavailable;
            // The old node ends the connections of a shard that it removes.
            let is_gone = || async { it.plan().await.topology[0].addr != addr };
            assert!(is_new || is_closed || is_gone().await, "{refused}");
            tokio::time::sleep(Duration::from_millis(10)).await;
            continue;
        }
        // Whatever has happened to the shard meanwhile.
        add_vectors_of(&addr, &keys).await.unwrap();
        ended();
        texts.extend(keys.iter().map(|key| format!("document {key}")));
        client.rows.store(texts.len() as u64, Ordering::Relaxed);
    }
    texts
}

/// `it` moves while a client that never pauses writes to it, in at most 60 rounds. It
/// brings `batch` documents and then their vectors, again and again.
async fn moves_under_a_steady_client(it: Arc<Move>, batch: usize) {
    it.c.set_before_complete(None);
    let client = Arc::new(Steady {
        it: it.clone(),
        batch,
        calls: AtomicU64::new(0),
        rows: AtomicU64::new(0),
        is_done: AtomicBool::new(false),
    });
    let texts = tokio::spawn(write(client.clone()));
    for _ in 0..60 {
        let _ = it.c.run_once().await;
        let _ = it.a.run_once().await;
        // A slow client can have been turned away by `a` each time. It goes on at `c`.
        if it.a.shard_ids().is_empty() && client.rows.load(Ordering::Relaxed) > 0 {
            break;
        }
        let ended = client.calls.load(Ordering::Relaxed);
        while client.calls.load(Ordering::Relaxed) < ended + 2 && !texts.is_finished() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    client.is_done.store(true, Ordering::Relaxed);
    let texts = texts.await.unwrap();
    assert!(it.a.shard_ids().is_empty(), "{:?}", it.plan().await);
    assert!(!texts.is_empty());
    *it.tried.lock().unwrap() = texts.len() as u64;
    assert_eq!(it.moved().await, texts);
    it.ended();
}

/// The client brings rows one by one, or many documents and then their vectors. There
/// is hardly a moment in which every row is whole and the copy lacks none. The shard
/// moves all the same, and each document that it took gets its vector. A round takes
/// longer than a call, so no call that has begun fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_moves_while_a_client_never_pauses() {
    for batch in [1, 40] {
        let it = Move::begun(&format!("steady-{batch}"), Writes::ToTheOldNode).await;
        moves_under_a_steady_client(it, batch).await;
    }
}

/// On a slow disk every catch-up takes longer than a tick, however few rows are left.
/// Here the tick is shorter than any catch-up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_moves_when_no_catch_up_is_shorter_than_a_tick() {
    for batch in [1, 40] {
        let it = Move::with_ticks_of(&format!("slow-{batch}"), 1).await;
        moves_under_a_steady_client(it, batch).await;
    }
}
