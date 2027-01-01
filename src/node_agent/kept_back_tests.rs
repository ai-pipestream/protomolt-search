//! A copy that turned another node's image down and keeps its rows is a ready copy again
//! once the node that it has always followed is the primary again: it stands in that
//! node's log, so no image comes that would take the mark off. The mark stays while the
//! copy can have a record that its primary lacks.

use std::sync::atomic::Ordering;

use super::host::node_health;
use super::lead_tests::{started_again, two_copies};
use super::moves_tests::Move;
use super::split::retry_tests::{add_rows, copied, directory};
use super::takeover_tests::texts_at;
use crate::pb::{ClusterPlan, ShardReplicaState};

async fn record_of(it: &Move, node_id: &str) -> ShardReplicaState {
    let plan = it.plan().await;
    let copy = plan.replicas.iter().find(|it| it.node_id == node_id);
    copy.unwrap().clone()
}

/// The primary was lost, `b` took over with fewer records, and `c` turned its image down.
/// Then `b` is lost, and `a` is back with every record.
async fn c_kept_its_rows_from_b(tag: &str) -> std::sync::Arc<Move> {
    let it = two_copies(tag).await;
    let a_addr = it.a.shard_addr("s0").unwrap();
    let dir = directory(&format!("{tag}-b"));
    let (_b, b_addr, _server) = copied(dir.join("b"), &a_addr).await;
    add_rows(&a_addr, &["on a and c".into()]).await.unwrap();
    it.c.run_once().await.unwrap();
    add_rows(&b_addr, &["on b".into()]).await.unwrap();

    let action = it.record_of_the_plane.order_copy("s0", "c");
    let b = ShardReplicaState {
        node_id: "b".into(),
        addr: b_addr,
        ..record_of(&it, "a").await
    };
    let node = it.c.served("s0").unwrap().node;
    let plan = it.plan().await;
    let refused = it.c.take_image(&action, &b, &plan, &node).await;
    let refused = refused.expect_err("the image of b went over the copy");
    assert!(refused.contains("give-up-copy"), "{refused}");
    std::fs::remove_dir_all(&dir).unwrap();
    it.c.report_all().await.unwrap();
    let c = record_of(&it, "c").await;
    assert!(!c.ready && c.keeps_its_rows, "{c:?}");
    it
}

/// With a copy action of the plan or without one: `c` reads on in the log of `a`, which
/// shows that `a` has all it has. Then `a` is lost, and `c` takes over with every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_kept_its_rows_is_ready_again_when_its_primary_is_back() {
    for is_planned in [true, false] {
        let it = c_kept_its_rows_from_b(&format!("kept-back-{is_planned}")).await;
        let installs = it.c.inner.stats.installs.load(Ordering::Relaxed);
        match is_planned {
            true => it.c.run_once().await.unwrap(),
            false => {
                let nothing_to_do = ClusterPlan {
                    actions: Vec::new(),
                    ..it.plan().await
                };
                it.c.follow_primaries(&nothing_to_do).await.unwrap();
            }
        }
        it.c.report_all().await.unwrap();
        let c = record_of(&it, "c").await;
        assert!(
            c.ready && !c.keeps_its_rows,
            "planned {is_planned}: {:?}",
            it.plan().await
        );
        let now = it.c.inner.stats.installs.load(Ordering::Relaxed);
        assert_eq!(now, installs, "an image was laid in");
        it.reconcile().await;
        it.c.run_once().await.unwrap();
        it.reconcile().await;
        assert!(it.plan().await.actions.is_empty(), "{:?}", it.plan().await);

        it.lose(&it.a).await;
        assert_eq!(it.primary().await, "c", "planned {is_planned}");
        it.c.lead_once().await.unwrap();
        let addr = it.c.shard_addr("s0").unwrap();
        add_rows(&addr, &["on c alone".into()]).await.unwrap();
        let texts = texts_at(&addr).await;
        for text in ["on a and c", "on c alone"] {
            assert!(texts.iter().any(|it| it.contains(text)), "{text}");
        }
        it.a.stop();
        it.ended();
    }
}

/// `a` lost its last records in a crash and went on: `c` stands in the log of `a` under
/// its name of before, past the cut, so it can have what `a` lacks. The mark stays,
/// whether a round has an action for `c` or only follows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_past_the_cut_of_its_primary_goes_on_keeping_its_rows() {
    let it = two_copies("kept-past-the-cut").await;
    let a = started_again(&it, &it.a).await;
    a.register().await.unwrap();
    a.lead_once().await.unwrap();
    let addr = a.shard_addr("s0").unwrap();
    add_rows(&addr, &["after the crash".into()]).await.unwrap();
    a.report_all().await.unwrap();
    let live = node_health(&addr, Default::default()).await.unwrap();
    let before = live.wal_earlier_logs.first().unwrap().clone();
    it.c.update_placed("s0", |placed| {
        placed.cursor_log = before.log_id.clone();
        placed.cursor_clock = before.end_clock + 1;
        placed.cursor_log_made_from = None;
        placed.cursor_log_earlier.clear();
    })
    .unwrap();
    let source = record_of(&it, "a").await;
    let node = it.c.served("s0").unwrap().node;
    let refused = it.c.lacks_rows_of_source(&node, &source).await;
    assert!(refused.unwrap_err().contains("went on from it"));
    let cursor = it.c.placed("s0").unwrap();
    assert!(cursor.goes_on_from("a") && !cursor.keeps_its_rows.is_empty());

    it.record_of_the_plane.order_copy("s0", "c");
    for _ in 0..3 {
        assert!(it.c.run_once().await.is_err());
        let _ = it.c.follow_primaries(&it.plan().await).await;
        it.c.report_all().await.unwrap();
        let c = record_of(&it, "c").await;
        assert!(!c.ready && c.keeps_its_rows, "{c:?}");
    }
    let after = it.c.placed("s0").unwrap();
    assert_eq!(after.cursor_clock, cursor.cursor_clock);
    a.stop();
    it.ended();
}
