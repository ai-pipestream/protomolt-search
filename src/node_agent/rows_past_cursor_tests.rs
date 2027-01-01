//! The node of a primary is lost while its copies catch up. They stand at the same place in
//! its log, and one of them has got more whole rows past it than the other.

use super::closed_tests::over;
use super::cut_off_round_tests::cursor_of;
use super::lead_tests::started_again;
use super::moves_tests::{lose, Move, Writes};
use super::place::{Held, HeldAtCursor};
use super::split::retry_tests::{add_rows, agent_with, ROWS};
use super::{NodeAgent, PlacedShard};
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{DeleteDocumentsRequest, FlushRequest, HealthResponse, PlacementAction};
use crate::replication::cut_off_round_tests::cut_off_round;
use crate::replication::sync_once_within;

/// `a` has the shard, `c` and a third node have copies of it.
pub(super) async fn three_copies(tag: &str) -> (std::sync::Arc<Move>, NodeAgent) {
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

/// A round of a client's call that the log of `a` gets after the rows of both copies.
/// A document without its vector and a delete make no row whole, and the client had its
/// answer for both. Of copies with as many whole rows the one that got it takes over, by
/// whichever name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_copy_with_more_of_the_cut_off_round_takes_over() {
    for is_delete in [true, false] {
        for first_by_name in [true, false] {
            let tag = format!("parts-{is_delete}-{first_by_name}");
            let (it, b) = three_copies(&tag).await;
            let further = if first_by_name { &b } else { &it.c };
            if is_delete {
                let mut client = NodeServiceClient::connect(it.old_addr.clone())
                    .await
                    .unwrap();
                let delete = DeleteDocumentsRequest {
                    doc_ids: vec![3],
                    ..Default::default()
                };
                client.delete_documents(delete).await.unwrap();
                has_all_but_the_note(&it, further).await;
            } else {
                add_rows(&it.old_addr, &["alone".into()]).await.unwrap();
                let node = further.shards()["s0"].node.clone();
                cut_off_round(&cursor_of(&it, further), &node).await;
            }
            for node in [&b, &it.c] {
                node.report_all().await.unwrap();
                assert_eq!(rows_past(&it, node).await, 0);
            }
            lose(&it.record_of_the_plane, &it.a, &[&b, &it.c]).await;
            assert_eq!(it.primary().await, further.node_id(), "{tag}");
            let addr = further.shard_addr("s0").unwrap();
            let held = super::host::node_health(&addr, Default::default()).await;
            let held = held.unwrap();
            let (slots, deleted) = (held.document_slots, held.deleted_docs);
            let expected = if is_delete { (ROWS, 1) } else { (ROWS + 1, 0) };
            assert_eq!((slots, deleted), expected, "{tag}");
            b.stop();
            it.ended();
        }
    }
}

/// The copy that got a confirmed delete past its noted place takes over, leads, takes no
/// write and is lost. The other copy stands at that place without the delete, and the
/// shard waits for the one that has it. Here the new log already states no quiet on its
/// own, so this holds the outcome in place; the plane's rule for a copy that reports
/// rows past its place is pinned in `control_plane::tests::took_over`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_primary_past_its_place_is_not_replaced_by_a_copy_at_the_place() {
    let (it, b) = three_copies("past-the-place").await;
    let mut client = NodeServiceClient::connect(it.old_addr.clone())
        .await
        .unwrap();
    let delete = DeleteDocumentsRequest {
        doc_ids: vec![3],
        ..Default::default()
    };
    client.delete_documents(delete).await.unwrap();
    has_all_but_the_note(&it, &b).await;
    for node in [&b, &it.c] {
        node.report_all().await.unwrap();
    }
    lose(&it.record_of_the_plane, &it.a, &[&b, &it.c]).await;
    assert_eq!(it.primary().await, "b");
    // `c` takes nothing from `b` here: it stays at the place without the delete.
    for _ in 0..2 {
        let _ = b.run_once().await;
        let _ = b.report_all().await;
    }
    let addr = it.c.shard_addr("s0").unwrap();
    let c_has = super::host::node_health(&addr, Default::default()).await;
    assert_eq!(c_has.unwrap().deleted_docs, 0, "c got the delete after all");
    lose(&it.record_of_the_plane, &b, &[&it.c]).await;
    it.reconcile().await;
    let now = it.primary().await;
    b.stop();
    it.ended();
    assert_eq!(
        now, "b",
        "c leads without the delete that a client was told of"
    );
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
        b.placed("s0")
            .unwrap()
            .past_cursor(&held.unwrap())
            .whole_rows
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
        holds_vectors: num_vectors > 0,
        ..Default::default()
    };
    let placed = |leads, held_at_cursor: Option<HealthResponse>| PlacedShard {
        leads,
        held_at_cursor: held_at_cursor.as_ref().map(HeldAtCursor::of),
        ..Default::default()
    };
    let follower = placed(false, Some(held(1, 5, 5)));
    assert_eq!(follower.past_cursor(&held(1, 7, 9)).whole_rows, 2);
    assert_eq!(follower.past_cursor(&held(1, 7, 6)).whole_rows, 1);
    assert_eq!(follower.past_cursor(&held(2, 7, 7)).whole_rows, 0);
    let of_text = placed(false, Some(held(1, 0, 5)));
    assert_eq!(of_text.past_cursor(&held(1, 0, 8)).whole_rows, 3);
    let primary = placed(true, Some(held(1, 5, 5)));
    assert_eq!(primary.past_cursor(&held(1, 7, 7)).whole_rows, 0);
    assert_eq!(
        placed(false, None).past_cursor(&held(1, 7, 7)).whole_rows,
        0
    );
}

/// A shard with words only counts its sealed rows as vectors, and others not. They are no
/// vectors, and each document is a whole row whether it is sealed or not.
#[test]
fn a_document_of_a_shard_without_vectors_is_one_row_and_one_part() {
    let held = |sealed, document_slots| HealthResponse {
        wal_generation: 1,
        num_vectors: sealed,
        document_slots,
        holds_vectors: false,
        ..Default::default()
    };
    let placed = PlacedShard {
        held_at_cursor: Some(HeldAtCursor::of(&held(5, 5))),
        ..Default::default()
    };
    for now in [held(5, 8), held(8, 8)] {
        let past = placed.past_cursor(&now);
        assert_eq!((past.whole_rows, past.parts), (3, 3), "{now:?}");
    }
}

/// Each document, vector and delete past the noted place is a part, also where it makes no
/// row whole. A note from before parts were counted shows none.
#[test]
fn parts_are_counted_past_the_place() {
    let held = |num_vectors, document_slots, deleted_docs| HealthResponse {
        wal_generation: 1,
        num_vectors,
        document_slots,
        deleted_docs,
        holds_vectors: true,
        ..Default::default()
    };
    let mut placed = PlacedShard {
        held_at_cursor: Some(HeldAtCursor::of(&held(5, 5, 1))),
        ..Default::default()
    };
    for (now, whole_rows, parts) in [
        (held(5, 5, 1), 0, 0),
        (held(5, 8, 1), 0, 3),
        (held(7, 5, 1), 0, 2),
        (held(5, 5, 4), 0, 3),
        (held(7, 8, 2), 2, 6),
    ] {
        let past = placed.past_cursor(&now);
        assert_eq!((past.whole_rows, past.parts), (whole_rows, parts));
    }
    placed.held_at_cursor.as_mut().unwrap().filled = None;
    let past = placed.past_cursor(&held(7, 8, 2));
    assert_eq!((past.whole_rows, past.parts), (2, 0));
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
    let follows = Some((&cutoff, &[][..], Held::of(&held(3))));
    super::image::note_the_image(&mut placed, &source, &action, true, follows);
    assert_eq!(placed.cursor_clock, 40);
    assert_eq!(placed.past_cursor(&held(3)).whole_rows, 0);
    assert_eq!(placed.past_cursor(&held(4)).whole_rows, 1);
}
