//! A former primary's copy can hold the only copy of a confirmed row: no image of
//! the new primary goes over it, whenever the plane looks, and the way out that the
//! plan names works (issue 410, first review of PR 412).

use super::closed_tests::over;
use super::lead_tests::two_copies;
use super::moves_tests::{lose, Move};
use super::split::retry_tests::add_rows;
use super::takeover_tests::texts_at;
use super::NodeAgent;
use std::sync::Arc;

const ONLY_ON_A: &str = "only on a";
const LATER_ON_C: &str = "later on c";

async fn has(agent: &NodeAgent, text: &str) -> bool {
    let Some(addr) = agent.shard_addr("s0") else {
        return false;
    };
    texts_at(&addr).await.iter().any(|it| it.contains(text))
}

/// `a` leads and `c` follows. `a` takes a row that no report tells of and is lost;
/// `c` leads, takes a row and reports, and `a` signs on again.
async fn a_is_back_with_a_row_of_its_own(tag: &str) -> Arc<Move> {
    let it = two_copies(tag).await;
    it.a.report_all().await.unwrap();
    let a_addr = it.a.shard_addr("s0").unwrap();
    add_rows(&a_addr, &[ONLY_ON_A.into()]).await.unwrap();
    it.lose(&it.a).await;
    assert_eq!(it.primary().await, "c");
    it.c.lead_once().await.unwrap();
    let c_addr = it.c.shard_addr("s0").unwrap();
    add_rows(&c_addr, &[LATER_ON_C.into()]).await.unwrap();
    it.c.report_all().await.unwrap();
    it.a.register().await.unwrap();
    it
}

/// A few rounds of both nodes, then whether `a` still has its row.
async fn a_keeps_its_row(it: &Move) -> bool {
    for _ in 0..4 {
        let _ = it.a.run_once().await;
        let _ = it.c.run_once().await;
        let _ = it.a.report_all().await;
    }
    has(&it.a, ONLY_ON_A).await
}

/// The plane looks after `a` signs on again and before its first report: the
/// position `a` stated before it was lost does not stand for what it has now.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_former_primary_back_before_its_report_keeps_its_rows() {
    for looks_first in [false, true] {
        let it = a_is_back_with_a_row_of_its_own(&format!("old-copy-back-{looks_first}")).await;
        if looks_first {
            // A report of any node makes the plane look.
            it.c.report_all().await.unwrap();
            it.reconcile().await;
        }
        it.a.report_all().await.unwrap();
        it.reconcile().await;
        let kept = a_keeps_its_row(&it).await;
        it.a.stop();
        it.ended();
        assert!(
            kept,
            "the only copy of a row was overwritten ({looks_first})"
        );
    }
}

/// `a` has reported, and then the lease of the new primary ends for a while: the
/// plane does not replace the expired primary with an image over `a`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_old_copy_is_kept_while_the_new_primary_is_away() {
    let it = a_is_back_with_a_row_of_its_own("old-copy-away").await;
    it.a.report_all().await.unwrap();
    it.reconcile().await;
    lose(&it.record_of_the_plane, &it.c, &[&it.a]).await;
    it.c.register().await.unwrap();
    it.c.report_all().await.unwrap();
    let kept = a_keeps_its_row(&it).await;
    it.a.stop();
    it.ended();
    assert!(kept, "the only copy of a row was overwritten");
}

/// The way out that the plan names for such a copy: its files are moved away and
/// the copy is given up; the node then takes an image of the new primary.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_old_copy_given_up_takes_an_image() {
    let it = two_copies("old-copy-given-up").await;
    it.lose(&it.a).await;
    it.c.lead_once().await.unwrap();
    let c_addr = it.c.shard_addr("s0").unwrap();
    add_rows(&c_addr, &[LATER_ON_C.into()]).await.unwrap();
    it.c.report_all().await.unwrap();
    it.a.register().await.unwrap();
    it.a.report_all().await.unwrap();
    it.reconcile().await;
    let shard = it.a.shards().remove("s0").unwrap();
    shard.stop().await;
    let data = it.a.inner.config.data_dir.clone();
    let away = data.parent().unwrap().join("s0-moved-away");
    std::fs::rename(data.join("unnamed/shards/s0"), away).unwrap();
    super::give_up_copy(&data, "", "s0").unwrap();
    let a = over(it.plane.clone(), it.a.inner.config.clone());
    a.open_placed().await.unwrap();
    a.register().await.unwrap();
    for _ in 0..4 {
        let _ = a.report_all().await;
        let _ = a.run_once().await;
        let _ = it.c.report_all().await;
        let _ = it.c.run_once().await;
    }
    let whole = has(&a, LATER_ON_C).await;
    a.stop();
    it.a.stop();
    it.ended();
    assert!(whole, "the given-up copy did not take an image");
}
