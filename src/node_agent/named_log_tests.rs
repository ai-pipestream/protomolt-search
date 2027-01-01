//! A follower takes an image of its source the lenient way only in a log that the
//! source's log names (`overwrite::why_it_keeps_its_rows`). These tests show that a
//! healthy follower, one with no records of its own, stays named whichever way its
//! source went on, and that one in a log no longer named keeps its files, is no
//! ready copy, and takes the image once an operator gives it up.

use std::sync::atomic::Ordering;

use super::closed_tests::over;
use super::lead_tests::{started_again, two_copies};
use super::moves_tests::Move;
use super::split::retry_tests::add_rows;
use super::takeover_tests::texts_at;
use super::NodeAgent;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{CompactShardRequest, ShardReplicaState};

async fn has(agent: &NodeAgent, text: &str) -> bool {
    let Some(addr) = agent.shard_addr("s0") else {
        return false;
    };
    texts_at(&addr).await.iter().any(|it| it.contains(text))
}

async fn copy_of(it: &Move, node_id: &str) -> ShardReplicaState {
    let plan = it.plan().await;
    let copy = plan.replicas.iter().find(|it| it.node_id == node_id);
    copy.unwrap().clone()
}

async fn compact(agent: &NodeAgent) {
    let addr = agent.shard_addr("s0").unwrap();
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let request = CompactShardRequest::default();
    client.compact_shard(request).await.unwrap();
}

/// How `a` goes on while `c`, its follower, takes nothing from it.
#[derive(Clone, Copy, Debug)]
enum Way {
    /// `a` takes rows.
    TakesRows,
    /// `a` starts again between two polls of `c`, and takes a row.
    Restarts,
    /// Twice.
    RestartsTwice,
    /// `a` compacts its log.
    Compacts,
    /// `a` starts again, then compacts three times.
    RestartsAndCompacts,
}

/// `c` follows `a` and falls behind while `a` goes on `way`: the check before an
/// image finds `c`'s log named by `a`'s and lets the image in.
async fn falls_behind(way: Way) {
    let it = two_copies(&format!("named-{way:?}")).await;
    let mut a = None;
    let restarts = match way {
        Way::Restarts | Way::RestartsAndCompacts => 1,
        Way::RestartsTwice => 2,
        _ => 0,
    };
    for _ in 0..restarts {
        let again = started_again(&it, a.as_ref().unwrap_or(&it.a)).await;
        again.register().await.unwrap();
        again.lead_once().await.unwrap();
        a = Some(again);
    }
    let a = a.as_ref().unwrap_or(&it.a);
    let addr = a.shard_addr("s0").unwrap();
    add_rows(&addr, &["while c is behind".into()])
        .await
        .unwrap();
    let compactions = match way {
        Way::Compacts => 1,
        Way::RestartsAndCompacts => 3,
        _ => 0,
    };
    for _ in 0..compactions {
        add_rows(&addr, &["one more".into()]).await.unwrap();
        compact(a).await;
    }
    a.report_all().await.unwrap();
    let placed = it.c.placed("s0").unwrap();
    assert!(placed.goes_on_from("a") && !placed.cursor_log.is_empty());
    let node = it.c.served("s0").unwrap().node;
    let checked =
        it.c.lacks_rows_of_source(&node, &copy_of(&it, "a").await)
            .await;
    a.stop();
    it.a.stop();
    it.ended();
    let live = checked.unwrap_or_else(|refused| panic!("{way:?}: {refused}"));
    assert!(live.is_some(), "{way:?}: a gave no answer");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_behind_its_source_stays_named() {
    for way in [
        Way::TakesRows,
        Way::Restarts,
        Way::RestartsTwice,
        Way::Compacts,
        Way::RestartsAndCompacts,
    ] {
        falls_behind(way).await;
    }
}

/// A few rounds of the two nodes.
async fn rounds(one: &NodeAgent, other: &NodeAgent) {
    for _ in 0..4 {
        let _ = one.report_all().await;
        let _ = one.run_once().await;
        let _ = other.report_all().await;
        let _ = other.run_once().await;
    }
}

/// Two takeovers in a row, each copy with no row of its own when it comes back:
/// each takes an image of the other and has its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_back_after_each_of_two_takeovers_takes_an_image() {
    let it = two_copies("named-two-takeovers").await;
    it.lose(&it.a).await;
    it.c.lead_once().await.unwrap();
    let c_addr = it.c.shard_addr("s0").unwrap();
    add_rows(&c_addr, &["on c".into()]).await.unwrap();
    it.a.register().await.unwrap();
    rounds(&it.c, &it.a).await;
    let first = has(&it.a, "on c").await;

    it.lose(&it.c).await;
    it.a.lead_once().await.unwrap();
    let a_addr = it.a.shard_addr("s0").unwrap();
    add_rows(&a_addr, &["on a again".into()]).await.unwrap();
    it.c.register().await.unwrap();
    rounds(&it.a, &it.c).await;
    let second = has(&it.c, "on a again").await;
    it.a.stop();
    it.ended();
    assert!(first, "a did not take the image of c");
    assert!(second, "c did not take the image of a");
}

/// `c` follows `a`, in a log that `a`'s log no longer names (a list dropped the name,
/// or `a` was restored from an image older than that log): no image goes over it, its
/// files stay, and it is reported as no ready copy. Moved away and given up, the copy
/// takes the image of `a`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_in_a_log_no_longer_named_keeps_its_rows_until_given_up() {
    let it = two_copies("named-dropped").await;
    it.c.update_placed("s0", |placed| {
        placed.cursor_log = "an identity whose name a list dropped".into();
        placed.cursor_log_made_from = None;
        placed.cursor_log_earlier.clear();
    })
    .unwrap();
    assert!(it.c.placed("s0").unwrap().goes_on_from("a"));
    let installs = it.c.inner.stats.installs.load(Ordering::Relaxed);
    let plan = it.plan().await;
    let node = it.c.served("s0").unwrap().node;
    let action = it.record_of_the_plane.order_copy("s0", "c");
    let source = copy_of(&it, "a").await;
    let laid_in = it.c.take_image(&action, &source, &plan, &node).await;
    let refused = laid_in.expect_err("the image went over the copy");
    assert!(refused.contains("no longer names"), "{refused}");
    assert!(refused.contains("give-up-copy --data-dir="), "{refused}");
    let now = it.c.inner.stats.installs.load(Ordering::Relaxed);
    assert_eq!(now, installs, "an image was laid in");
    assert!(!it.c.placed("s0").unwrap().keeps_its_rows.is_empty());
    it.c.report_all().await.unwrap();
    assert!(!copy_of(&it, "c").await.ready, "a ready copy");

    let shard = it.c.shards().remove("s0").unwrap();
    shard.stop().await;
    let data = it.c.inner.config.data_dir.clone();
    let away = data.parent().unwrap().join("s0-moved-away");
    std::fs::rename(data.join("unnamed/shards/s0"), &away).unwrap();
    super::give_up_copy(&data, "", "s0").unwrap();
    let a_addr = it.a.shard_addr("s0").unwrap();
    add_rows(&a_addr, &["on a after the give-up".into()])
        .await
        .unwrap();
    let c = over(it.plane.clone(), it.c.inner.config.clone());
    c.open_placed().await.unwrap();
    c.register().await.unwrap();
    rounds(&it.a, &c).await;
    let whole = has(&c, "on a after the give-up").await;
    let moved = away.join("placed.toml").is_file();
    c.stop();
    it.a.stop();
    it.ended();
    assert!(moved, "the files moved away");
    assert!(whole, "the given-up copy did not take an image");
}

/// The primary is lost for good while `c`, the only other copy, keeps its rows from it. An
/// operator has `c` lead: it is a ready primary from its first report on, takes rows, and
/// keeps nothing back any more. The next copy is made from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_kept_its_rows_leads_when_it_is_forced() {
    let it = two_copies("named-forced").await;
    it.c.update_placed("s0", |placed| {
        placed.cursor_log = "an identity whose name a list dropped".into();
        placed.cursor_log_made_from = None;
        placed.cursor_log_earlier.clear();
    })
    .unwrap();
    let plan = it.plan().await;
    let node = it.c.served("s0").unwrap().node;
    let action = it.record_of_the_plane.order_copy("s0", "c");
    let source = copy_of(&it, "a").await;
    let laid_in = it.c.take_image(&action, &source, &plan, &node).await;
    laid_in.expect_err("the image went over the copy");
    it.c.report_all().await.unwrap();

    it.lose(&it.a).await;
    assert_eq!(
        it.primary().await,
        "a",
        "a copy that is not ready took over"
    );
    super::lost_rows_tests::force(&it.plane, "c").await;
    it.c.report_all().await.unwrap();
    assert!(copy_of(&it, "c").await.ready, "the primary is not ready");
    it.c.lead_once().await.unwrap();
    assert!(it.c.placed("s0").unwrap().keeps_its_rows.is_empty());
    let addr = it.c.shard_addr("s0").unwrap();
    add_rows(&addr, &["on c alone".into()]).await.unwrap();
    assert!(has(&it.c, "on c alone").await);

    let mut config = it.c.inner.config.clone();
    config.node_id = "d".into();
    config.data_dir = config.data_dir.parent().unwrap().join("data-of-d");
    let d = over(it.plane.clone(), config);
    d.register().await.unwrap();
    rounds(&it.c, &d).await;
    assert!(has(&d, "on c alone").await, "no copy of the new primary");
    d.stop();
    it.a.stop();
    it.ended();
}

/// `c` has an image and never caught up with `a` since, and turns the next image down.
/// Only an operator can have it lead. Its rows are the shard's then, so it is ready and
/// the searches go to it, also once `a` is back, and also when it took its mark back before
/// it heard of that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_never_caught_up_is_ready_once_it_is_forced() {
    for is_marked in [true, false] {
        let it = two_copies(&format!("forced-{is_marked}")).await;
        let marked = it.c.update_placed("s0", |placed| {
            placed.keeps_its_rows = "its log is apart from the source's".into();
            placed.ready = false;
        });
        marked.unwrap();
        it.c.report_all().await.unwrap();
        it.lose(&it.a).await;
        let before = it.plan().await;
        it.c.ready_by_force("s0", &before).unwrap();
        assert!(!it.c.placed("s0").unwrap().ready, "nobody has forced it");
        super::lost_rows_tests::force(&it.plane, "c").await;
        if !is_marked {
            let read_on =
                it.c.update_placed("s0", |placed| placed.keeps_its_rows.clear());
            read_on.unwrap();
        }
        it.c.report_all().await.unwrap();
        assert!(copy_of(&it, "c").await.ready, "marked {is_marked}");
        it.c.lead_once().await.unwrap();
        assert!(it.c.placed("s0").unwrap().ready, "marked {is_marked}");
        it.c.report_all().await.unwrap();

        it.a.register().await.unwrap();
        it.a.report_all().await.unwrap();
        let plan = it.plan().await;
        let route = plan.topology[0].addr.clone();
        assert_eq!(route, it.c.shard_addr("s0").unwrap(), "{plan:?}");
        it.a.stop();
        it.ended();
    }
}

/// A node that was killed while an image went over a copy has no whole shard on record. If
/// the copy never was ready, it is not offered as one that keeps its rows, and a plan that
/// has it as the primary, as of a restored plane, does not make it ready.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_between_two_images_is_not_forced() {
    let it = two_copies("between-images").await;
    // One that was ready before had a whole shard.
    for was_ready in [true, false] {
        let cut_off = it.c.update_placed("s0", |placed| {
            placed.keeps_its_rows = "its log is apart from the source's".into();
            placed.installed = false;
            placed.ready = was_ready;
        });
        cut_off.unwrap();
        it.c.report_all().await.unwrap();
        let c = copy_of(&it, "c").await;
        assert_eq!((c.ready, c.keeps_its_rows), (false, was_ready), "{c:?}");
    }
    it.lose(&it.a).await;
    let mut control = it.c.control().await.unwrap();
    let request = crate::pb::ForcePromoteReplicaRequest {
        shard_id: "s0".into(),
        node_id: "c".into(),
        accept_record_loss: true,
        ..Default::default()
    };
    let refused = control.force_promote_replica(request).await.unwrap_err();
    assert!(
        refused.message().contains("can lack any part"),
        "{refused:?}"
    );

    let mut plan = it.plan().await;
    for copy in &mut plan.replicas {
        copy.role = 2 - i32::from(copy.node_id == "c");
    }
    let forced = |node_id: &str| crate::pb::ForcedPromotion {
        shard_id: "s0".into(),
        node_id: node_id.into(),
        ..Default::default()
    };
    plan.forced_promotions = vec![forced("a"), forced("c")];
    it.c.ready_by_force("s0", &plan).unwrap();
    assert!(!it.c.placed("s0").unwrap().ready);

    // Nor with a whole one, when an operator had another copy lead since, or the plan has
    // another as the primary.
    let whole = it.c.update_placed("s0", |placed| placed.installed = true);
    whole.unwrap();
    let (mut since, mut elsewhere) = (plan.clone(), plan.clone());
    since.forced_promotions.reverse();
    for copy in &mut elsewhere.replicas {
        copy.role = 1 + i32::from(copy.node_id == "c");
    }
    for (plan, is_ready) in [(&since, false), (&elsewhere, false), (&plan, true)] {
        it.c.ready_by_force("s0", plan).unwrap();
        assert_eq!(it.c.placed("s0").unwrap().ready, is_ready, "{plan:?}");
    }
    it.a.stop();
    it.ended();
}
