//! The last check before an image goes over a copy here: the node turns the image down
//! when the copy can have records that it lacks, whatever the plan says, and no row
//! comes in between the check and the image.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use super::lead_tests::two_copies;
use super::moves_tests::Move;
use super::split::retry_tests::add_rows;
use super::takeover_tests::texts_at;
use crate::pb::{PlacementAction, PlacementActionKind, ShardReplicaState};

/// A copy of `s0` from `a` to `c`, as the plane would send it.
fn copy_from_a() -> PlacementAction {
    PlacementAction {
        action_id: 998,
        shard_id: "s0".into(),
        kind: PlacementActionKind::CopyReplica as i32,
        target_node_id: "c".into(),
        source_node_id: "a".into(),
        ..Default::default()
    }
}

async fn source_a(it: &Move) -> ShardReplicaState {
    let plan = it.plan().await;
    let source = plan.replicas.iter().find(|it| it.node_id == "a");
    source.unwrap().clone()
}

/// `c` followed `a` in a log that `a` no longer places behind its own, as when `a`
/// went on from an older image of the shard: `c` keeps its rows, and the error names
/// the way out. Then the same copy back in `a`'s log takes the image.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_in_a_log_the_source_does_not_place_keeps_its_rows() {
    let it = two_copies("overwrite-apart").await;
    let before = it.c.placed("s0").unwrap();
    it.c.update_placed("s0", |placed| {
        placed.cursor_log = "a log that the source does not place".into();
        placed.cursor_log_made_from = None;
        placed.cursor_log_earlier.clear();
    })
    .unwrap();
    let (plan, source) = (it.plan().await, source_a(&it).await);
    let node = it.c.served("s0").unwrap().node;
    let installs = it.c.inner.stats.installs.load(Ordering::Relaxed);
    let laid_in = it.c.take_image(&copy_from_a(), &source, &plan, &node).await;
    let refused = laid_in.expect_err("the image went over the copy");
    assert!(refused.contains("give-up-copy"), "{refused}");
    assert!(refused.contains("does not place"), "{refused}");
    let now = it.c.inner.stats.installs.load(Ordering::Relaxed);
    assert_eq!(now, installs, "an image was laid in");
    it.c.update_placed("s0", |placed| *placed = before.clone())
        .unwrap();
    let laid_in = it.c.take_image(&copy_from_a(), &source, &plan, &node).await;
    laid_in.unwrap();
    it.a.stop();
    it.ended();
}

/// A client writes to `c` after the check and before the image goes in: the write is
/// turned down, since `c` follows `a` for the image, so no row of its own is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_row_comes_in_between_the_check_and_the_image() {
    let it = two_copies("overwrite-between").await;
    let (plan, source) = (it.plan().await, source_a(&it).await);
    let c_addr = it.c.shard_addr("s0").unwrap();
    let wrote = Arc::new(std::sync::Mutex::new(None));
    let (addr, said) = (c_addr.clone(), wrote.clone());
    it.c.set_before_install(Some(Arc::new(move || {
        let (addr, said) = (addr.clone(), said.clone());
        Box::pin(async move {
            let written = add_rows(&addr, &["between the check and the image".into()]).await;
            *said.lock().unwrap() = Some(written.is_ok());
        })
    })));
    let node = it.c.served("s0").unwrap().node;
    let laid_in = it.c.take_image(&copy_from_a(), &source, &plan, &node).await;
    it.c.set_before_install(None);
    let wrote = wrote.lock().unwrap().expect("the hook ran");
    let texts = texts_at(&c_addr).await;
    let kept = texts.iter().any(|it| it.contains("between the check"));
    it.a.stop();
    it.ended();
    assert!(
        !wrote || kept,
        "a row written in between was lost: {laid_in:?}"
    );
}
