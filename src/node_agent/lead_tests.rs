//! What becomes of a copy that has taken rows from clients and is no longer the
//! primary.

use super::moves_tests::{Move, Writes};

/// `a` has the shard, and `c` a copy of it.
async fn two_copies(tag: &str) -> std::sync::Arc<Move> {
    let it = Move::to_come(tag, Writes::AsRouted, 2).await;
    it.c.set_before_complete(None);
    it.a.report_all().await.unwrap();
    it.c.run_once().await.unwrap();
    assert_eq!(it.primary().await, "a");
    it
}

/// `a` was lost for a while, `c` took over and got a row, and then `c` was lost and
/// `a` was the primary again. So `c` has a row of its own, also when both count as
/// many, and the log of `a` alone does not make its copy whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_was_the_primary_gets_what_it_lacks() {
    for rows_since in [1, 0] {
        let it = two_copies(&format!("to-and-fro-{rows_since}")).await;
        it.lose(&it.a).await;
        it.c.run_once().await.unwrap();
        assert_eq!(it.primary().await, "c");
        assert!(it.takes_writes().await);
        it.a.register().await.unwrap();
        it.a.report_all().await.unwrap();
        it.lose(&it.c).await;
        assert_eq!(it.primary().await, "a");
        it.taken.lock().unwrap().clear();
        for _ in 0..rows_since {
            assert!(it.takes_writes().await);
        }
        it.c.register().await.unwrap();
        // It takes nothing from the log either until it has the image.
        let unlike = it.c.run_once().await.unwrap_err();
        assert!(unlike.contains("needs its image"), "{unlike}");

        it.empty_a().await;
        for _ in 0..4 {
            let _ = it.c.run_once().await;
            let _ = it.a.run_once().await;
        }
        assert!(it.a.shard_ids().is_empty(), "{rows_since} rows since");
        assert_eq!(it.primary().await, "c");
        assert_eq!(it.moved().await, *it.taken.lock().unwrap());
        it.ended();
    }
}
