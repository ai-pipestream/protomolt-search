//! A copy that waits for the end of a hand-over: it follows its primary until then,
//! goes on when the hand-over is called off, and takes nothing from the old primary
//! once it has taken over.

use super::moves::MOVES;
use super::moves_tests::{Move, Writes};
use super::split::retry_tests::add_rows;

/// `c` has caught up and waits for the last rows of `a`. Before `a` stops its writes,
/// `c` is to be emptied too, so the plane withdraws the copy. Then both are back, and
/// the plan has nothing left to do, but searches still go to `c`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_follows_again_after_its_hand_over_is_called_off() {
    for copies in [1, 2] {
        let it = Move::to_come(&format!("goes-on-{copies}"), Writes::AsRouted, copies).await;
        it.empty_a().await;
        it.c.run_once().await.unwrap();
        let waits = it.c.placed("s0").unwrap();
        assert!(waits.ready && waits.asks_to_close_for != 0 && waits.completed_action == 0);
        assert!(it.c.asks_of("s0", |asks| asks.since.is_some()));

        it.empty(&it.c).await;
        for node in [&it.a, &it.c] {
            node.register().await.unwrap();
            node.report_all().await.unwrap();
        }
        it.reconcile().await;
        let plan = it.plan().await;
        assert_eq!(
            (&plan.actions[..], &plan.refused_actions[..]),
            (&[][..], &[][..])
        );
        assert!(plan.replicas.iter().all(|copy| copy.ready), "{plan:?}");
        for _ in 0..3 {
            assert!(it.takes_writes().await);
        }
        it.c.run_once().await.unwrap();
        assert_eq!(
            it.moved().await,
            *it.taken.lock().unwrap(),
            "{copies} copies"
        );
        // It asks for nothing now, so a later hand-over starts its own time.
        assert!(it.c.asks_of("s0", |asks| asks.since.is_none()));
        assert_eq!(it.primary().await, "a");
        it.a.stop();
        it.ended();
    }
}

/// A copy that is not ready goes on with its action alone. One that is ready takes what
/// `a` still gets, and that ends nothing: `a` leads until it has closed the shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_follows_during_a_hand_over_once_it_is_ready() {
    let it = Move::begun("while-it-waits", Writes::AsRouted).await;
    it.c.set_before_complete(None);
    it.c.run_once().await.unwrap();
    let asked = it.plan().await;
    assert!(it.takes_writes().await);
    let before = it.c.placed("s0").unwrap();
    it.c.update_placed("s0", |placed| placed.ready = false)
        .unwrap();
    it.c.follow_primaries(&asked).await.unwrap();
    assert_eq!(it.moved().await.len(), 0);

    it.c.update_placed("s0", |placed| placed.ready = true)
        .unwrap();
    it.c.follow_primaries(&asked).await.unwrap();
    assert_eq!(it.moved().await, *it.taken.lock().unwrap());
    let after = it.c.placed("s0").unwrap();
    assert!(after.cursor_clock > before.cursor_clock);
    assert_eq!(after.asks_to_close_for, before.asks_to_close_for);
    assert_eq!(after.completed_action, 0);
    assert!(it.c.asks_of("s0", |asks| asks.since.is_some()));
    assert_eq!(it.primary().await, "a");

    it.a.run_once().await.unwrap();
    it.c.run_once().await.unwrap();
    assert_eq!(it.primary().await, "c");
    assert_eq!(it.moved().await, *it.taken.lock().unwrap());
    it.a.stop();
    it.ended();
}

/// `c` has taken the shard over, and its node has not written down that the plane took
/// the action as done. The old primary, open again by mistake, has a row that no client
/// may count on: `c` does not take it, by the plan of before or by today's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_has_taken_over_follows_the_old_primary_no_more() {
    let it = Move::begun("taken-over", Writes::AsRouted).await;
    it.c.set_before_complete(None);
    it.c.run_once().await.unwrap();
    it.a.run_once().await.unwrap();
    let before = it.plan().await;
    it.c.run_once().await.unwrap();
    assert_eq!(it.primary().await, "c");
    it.c.update_placed("s0", |placed| placed.completed_action = 0)
        .unwrap();
    let taken = it.moved().await;

    let old = it.a.served("s0").unwrap().node;
    old.lift_ingest_fence(MOVES);
    add_rows(&it.old_addr, &["a late one".into()])
        .await
        .unwrap();
    for plan in [&before, &it.plan().await] {
        let _ = it.c.follow_primaries(plan).await;
        assert_eq!(it.moved().await, taken);
    }
    drop(old);
    assert!(it.takes_writes().await);
    assert_eq!(it.moved().await.len(), taken.len() + 1);
    it.a.stop();
    it.ended();
}
