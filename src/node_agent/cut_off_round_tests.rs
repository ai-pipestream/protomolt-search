//! The node of a primary is lost while a copy catches up. The copy becomes the primary
//! with documents whose vectors it did not get.

use super::host::node_health;
use super::lead_tests::{refusal, started_again, two_copies};
use super::moves_tests::Move;
use super::split::retry_tests::{add_rows, ROWS};
use super::{NodeAgent, PlacedShard};
use crate::compaction::segment_staging_hook::{self, Point};
use crate::pb::HealthResponse;
use crate::replication::cut_off_round_tests::cut_off_round;
use crate::replication::ReplicaCursor;

async fn held_by(node: &NodeAgent) -> HealthResponse {
    let addr = node.shard_addr("s0").unwrap();
    node_health(&addr, Default::default()).await.unwrap()
}

/// Where the copy on `node` has noted that it stands in the log of `a`.
pub(super) fn cursor_of(it: &Move, node: &NodeAgent) -> ReplicaCursor {
    let placed = node.placed("s0").unwrap();
    ReplicaCursor {
        primary: it.old_addr.clone(),
        replica: node.shard_addr("s0").unwrap(),
        wal_generation: placed.cursor_generation,
        clock: placed.cursor_clock,
        log_id: placed.cursor_log,
        log_earlier: Vec::new(),
    }
}

/// `a` takes two rows, and `c` gets their documents alone.
async fn cut_off(it: &Move) {
    let keys = ["first", "second"].map(String::from);
    add_rows(&it.old_addr, &keys).await.unwrap();
    let node = it.c.shards()["s0"].node.clone();
    cut_off_round(&cursor_of(it, &it.c), &node).await;
    let held = held_by(&it.c).await;
    assert_eq!((held.num_vectors, held.document_slots), (ROWS, ROWS + 2));
}

/// The copy has its whole rows alone, and takes others.
async fn leads_with_whole_rows(it: &Move, c: &NodeAgent) {
    let placed = c.placed("s0").unwrap();
    assert!(placed.leads && placed.open && !placed.may_be_cut_off);
    let held = held_by(c).await;
    assert_eq!(
        (held.num_vectors, held.document_slots),
        (ROWS + 2, ROWS + 2)
    );
    assert_eq!((held.live_docs, held.waits_for_vector), (ROWS, None));
    it.takes_writes().await;
    let held = held_by(c).await;
    assert_eq!((held.num_vectors, held.live_docs), (ROWS + 3, ROWS + 1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_takes_rows_after_the_primary_was_lost_in_a_round() {
    let it = two_copies("lost-in-a-round").await;
    cut_off(&it).await;
    it.lose(&it.a).await;
    assert_eq!(it.primary().await, "c");
    it.c.run_once().await.unwrap();
    leads_with_whole_rows(&it, &it.c).await;
    it.ended();
}

/// `c` stops when it has noted that it leads, and before it has looked at the rows. The
/// node over its files that starts again.
async fn stopped_as_it_led(it: &Move) -> NodeAgent {
    cut_off(it).await;
    it.lose(&it.a).await;
    let as_noted = |placed: &mut PlacedShard| {
        (placed.leads, placed.open, placed.may_be_cut_off) = (true, true, true);
    };
    it.c.update_placed("s0", as_noted).unwrap();
    let node = it.c.shards()["s0"].node.clone();
    node.flush_before_exit().await.kept.unwrap();
    let c = started_again(it, &it.c).await;
    c.register().await.unwrap();
    c
}

/// It lets nobody in after the start until it has.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_stopped_as_it_began_to_lead_looks_at_its_rows_after_the_start() {
    let it = two_copies("stopped-as-it-led").await;
    let c = stopped_as_it_led(&it).await;
    let node = c.shards()["s0"].node.clone();
    node.rows_restored().await.unwrap();
    let why = "another node has the primary copy of the shard";
    assert!(refusal(&c).await.contains(why));
    assert_eq!(held_by(&c).await.document_slots, ROWS + 2);
    c.run_once().await.unwrap();
    leads_with_whole_rows(&it, &c).await;
    c.stop();
    it.ended();
}

/// The rows that the stop kept come back slowly. It looks once they are there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_looks_at_its_rows_after_the_kept_ones_are_back() {
    let it = two_copies("rows-come-back").await;
    let index = it.c.shards()["s0"].node.config.index_path.clone();
    segment_staging_hook::install_at(Point::DocumentsBack, index.unwrap(), |_| {
        std::thread::sleep(std::time::Duration::from_millis(500));
        Ok(())
    });
    let c = stopped_as_it_led(&it).await;
    assert!(!c.shards()["s0"].node.has_its_rows());
    c.run_once().await.unwrap();
    leads_with_whole_rows(&it, &c).await;
    c.stop();
    it.ended();
}
