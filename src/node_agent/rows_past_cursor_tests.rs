//! The node of a primary is lost while its copies catch up. They stand at the same place in
//! its log, and one of them has got more whole rows past it than the other.

use super::closed_tests::over;
use super::cut_off_round_tests::cursor_of;
use super::lead_tests::started_again;
use super::moves_tests::{lose, Move, Writes};
use super::split::retry_tests::{add_rows, agent_with, ROWS};
use super::state::HeldAtCursor;
use super::{NodeAgent, PlacedShard};
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{FlushRequest, HealthResponse, PlacementAction};
use crate::replication::cut_off_round_tests::cut_off_round;
use crate::replication::sync_once_within;

/// `a` has the shard, `c` and a third node have copies of it.
async fn three_copies(tag: &str) -> (std::sync::Arc<Move>, NodeAgent) {
    let it = Move::to_come(tag, Writes::AsRouted, 3).await;
    it.c.set_before_complete(None);
    it.a.report_all().await.unwrap();
    it.c.run_once().await.unwrap();
    let config = &it.c.inner.config;
    let dir = config.data_dir.parent().unwrap().join("b");
    let b = agent_with(&dir, "b", "http://plane", Vec::new());
    let b = over(it.plane.clone(), b.inner.config.clone());
    b.register().await.unwrap();
    it.reconcile().await;
    b.run_once().await.unwrap();
    (it, b)
}

/// `node` gets every row, and its round ends before it is noted.
async fn has_all_but_the_note(it: &Move, node: &NodeAgent) {
    let turn = node.shards()["s0"].node.follow_turn();
    let cursor = cursor_of(it, node);
    let round = sync_once_within(&cursor, Default::default(), turn).await;
    round.unwrap();
}

async fn rows_past(it: &Move, node: &NodeAgent) -> u64 {
    let copies = it.plan().await.replicas;
    let mut copies = copies.iter();
    let copy = copies.find(|copy| copy.node_id == node.node_id());
    copy.unwrap().rows_past_position
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_copy_with_more_whole_rows_takes_over() {
    // Also when the node of the copy with more is being emptied.
    for (first_by_name, is_emptied) in [(true, false), (false, false), (true, true)] {
        let tag = format!("whole-rows-{first_by_name}-{is_emptied}");
        let (it, b) = three_copies(&tag).await;
        let (whole, cut) = match first_by_name {
            true => (&b, &it.c),
            false => (&it.c, &b),
        };
        add_rows(&it.old_addr, &["first", "second"].map(String::from))
            .await
            .unwrap();
        has_all_but_the_note(&it, whole).await;
        let node = cut.shards()["s0"].node.clone();
        cut_off_round(&cursor_of(&it, cut), &node).await;
        for node in [&b, &it.c] {
            node.report_all().await.unwrap();
        }
        assert_eq!(rows_past(&it, whole).await, 2);
        assert_eq!(rows_past(&it, cut).await, 0, "their vectors are missing");
        if is_emptied {
            it.empty(whole).await;
            it.reconcile().await;
        }

        lose(&it.record_of_the_plane, &it.a, &[&b, &it.c]).await;
        assert_eq!(it.primary().await, whole.node_id());
        whole.run_once().await.unwrap();
        let addr = whole.shard_addr("s0").unwrap();
        let held = super::host::node_health(&addr, Default::default()).await;
        assert_eq!(held.unwrap().live_docs, ROWS + 2);
        b.stop();
        it.ended();
    }
}

/// The number is of the rows past the noted place, over a restart of the copy, and none is
/// left once a round is noted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_count_until_the_round_is_noted() {
    let (it, b) = three_copies("rows-past-restart").await;
    b.report_all().await.unwrap();
    assert_eq!(rows_past(&it, &b).await, 0);
    add_rows(&it.old_addr, &["first".into()]).await.unwrap();
    has_all_but_the_note(&it, &b).await;
    let node = b.shards()["s0"].node.clone();
    node.flush_before_exit().await.kept.unwrap();
    let b = started_again(&it, &b).await;
    b.register().await.unwrap();
    let node = b.shards()["s0"].node.clone();
    node.rows_restored().await.unwrap();
    b.report_all().await.unwrap();
    assert_eq!(rows_past(&it, &b).await, 1);
    b.run_once().await.unwrap();
    b.report_all().await.unwrap();
    assert_eq!(rows_past(&it, &b).await, 0);
    b.stop();
    it.ended();
}

/// A new image can bring the rows that the copy had past its place. They are not past the
/// place of the image, and the rows of a round after it are, though none was noted yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_count_from_a_new_image_on() {
    let (it, b) = three_copies("rows-past-image").await;
    let past = |b: NodeAgent| async move {
        let addr = b.shard_addr("s0").unwrap();
        let held = super::host::node_health(&addr, Default::default()).await;
        b.placed("s0").unwrap().rows_past_cursor(&held.unwrap())
    };
    add_rows(&it.old_addr, &["first".into()]).await.unwrap();
    has_all_but_the_note(&it, &b).await;
    assert_eq!(past(b.clone()).await, 1);

    let mut source = NodeServiceClient::connect(it.old_addr.clone())
        .await
        .unwrap();
    source.flush(FlushRequest {}).await.unwrap();
    // The plane didn't ask for this image, and a copy that is ready would refuse it.
    b.update_placed("s0", |placed| {
        (placed.ready, placed.installed) = (false, false)
    })
    .unwrap();
    let plan = it.plan().await;
    let mut copies = plan.replicas.iter();
    let primary = copies.find(|copy| copy.node_id == "a").unwrap();
    let action = PlacementAction {
        shard_id: "s0".into(),
        source_node_id: "a".into(),
        target_node_id: "b".into(),
        ..Default::default()
    };
    let node = b.shards()["s0"].node.clone();
    b.take_image(&action, primary, &plan, &node).await.unwrap();
    assert_eq!(past(b.clone()).await, 0);
    add_rows(&it.old_addr, &["second".into()]).await.unwrap();
    has_all_but_the_note(&it, &b).await;
    assert_eq!(past(b.clone()).await, 1);
    b.stop();
    it.ended();
}

/// The numbers of two generations of the copy's own log don't compare, a primary follows
/// nobody, and a row is whole with its document and its vector if the shard has vectors.
#[test]
fn rows_are_counted_within_one_generation_of_a_follower() {
    let held = |wal_generation, num_vectors, document_slots| HealthResponse {
        wal_generation,
        num_vectors,
        document_slots,
        ..Default::default()
    };
    let placed = |leads, held_at_cursor: Option<HealthResponse>| PlacedShard {
        leads,
        held_at_cursor: held_at_cursor.as_ref().map(HeldAtCursor::of),
        ..Default::default()
    };
    let follower = placed(false, Some(held(1, 5, 5)));
    assert_eq!(follower.rows_past_cursor(&held(1, 7, 9)), 2);
    assert_eq!(follower.rows_past_cursor(&held(1, 7, 6)), 1);
    assert_eq!(follower.rows_past_cursor(&held(2, 7, 7)), 0);
    let of_text = placed(false, Some(held(1, 0, 5)));
    assert_eq!(of_text.rows_past_cursor(&held(1, 0, 8)), 3);
    let primary = placed(true, Some(held(1, 5, 5)));
    assert_eq!(primary.rows_past_cursor(&held(1, 7, 7)), 0);
    assert_eq!(placed(false, None).rows_past_cursor(&held(1, 7, 7)), 0);
}

/// An image puts the copy at the place in the log where it was cut off, so rows are counted
/// from what the copy held with it, not from what it held at the place before.
#[test]
fn an_image_notes_what_the_copy_holds_at_its_place() {
    let held = |rows| HealthResponse {
        wal_generation: 2,
        num_vectors: rows,
        document_slots: rows,
        ..Default::default()
    };
    let mut placed = PlacedShard {
        held_at_cursor: Some(HeldAtCursor::of(&held(5))),
        ..Default::default()
    };
    let source = crate::pb::ShardReplicaState::default();
    let action = PlacementAction::default();
    let cutoff = (2, 40, "a".to_string());
    let follows = Some((&cutoff, &[][..], HeldAtCursor::of(&held(3))));
    super::image::note_the_image(&mut placed, &source, &action, true, follows);
    assert_eq!(placed.cursor_clock, 40);
    assert_eq!(placed.rows_past_cursor(&held(3)), 0);
    assert_eq!(placed.rows_past_cursor(&held(4)), 1);
}
