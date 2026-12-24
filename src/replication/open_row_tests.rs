//! A row whose document is on the source and whose vector is not, met by a
//! reader of the source's log. The source stays able to take the vector.

use super::live_fixture::{empty_reshard, Shard};
use super::{catch_up_children_once, health_of, sync_once, LiveReshardState, ReplicaCursor};
use crate::pb::FlushRequest;
use crate::replication::cutover::require_every_row;

/// Rows of the shard by their vectors and by their documents.
async fn rows(shard: &Shard) -> (u64, u64) {
    let health = health_of(&shard.addr, "shard").await.unwrap();
    (health.num_vectors, health.document_slots)
}

async fn add_row(shard: &mut Shard, row: u64) {
    shard.add_document(row, format!("text of row {row}")).await;
    shard.add_vector(row).await;
}

/// A source with row 0 on its child, and the document of row 1.
async fn an_open_row(name: &str) -> (Shard, Shard, LiveReshardState) {
    let mut source = Shard::start(&format!("{name}-source")).await;
    let child = Shard::start(&format!("{name}-child")).await;
    add_row(&mut source, 0).await;
    let state = empty_reshard(&source.addr, &[&child.addr]);
    let state = catch_up_children_once(&state).await.unwrap();
    source.add_document(1, "text of row 1".to_string()).await;
    (source, child, state)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_round_leaves_the_row_open_for_its_vector() {
    let (mut source, mut child, state) = an_open_row("open-round").await;
    let before = state.source_clock;
    let state = catch_up_children_once(&state).await.unwrap();
    assert_eq!((state.source_clock, rows(&child).await), (before, (1, 1)));
    source.add_vector(1).await;
    let state = catch_up_children_once(&state).await.unwrap();
    require_every_row(&state).await.unwrap();
    assert_eq!(rows(&child).await, (2, 2));
    assert_eq!(child.slot_of_vector(1).await, Some(1));
}

/// Nothing was written past the freeze of a cutover here, so to stop the
/// writer does not help.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cutover_says_which_row_is_open() {
    let (mut source, child, state) = an_open_row("open-cutover").await;
    let state = catch_up_children_once(&state).await.unwrap();
    let refusal = require_every_row(&state).await.unwrap_err();
    assert!(
        refusal.contains("2 documents and 1 vectors") && refusal.contains("call Flush"),
        "{refusal}"
    );
    // The operator says that no vector comes.
    source.client.flush(FlushRequest {}).await.unwrap();
    let state = catch_up_children_once(&state).await.unwrap();
    require_every_row(&state).await.unwrap();
    assert_eq!(rows(&child).await, (2, 2));
}

/// No vector is to come on a shard without a vector index. The writer that
/// goes around the coordinator is the cause here.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cutover_of_documents_alone_asks_to_stop_the_writer() {
    let mut source = Shard::without_vectors("plain-cutover-source").await;
    let child = Shard::without_vectors("plain-cutover-child").await;
    source.add_document(0, "text of row 0".to_string()).await;
    let state = empty_reshard(&source.addr, &[&child.addr]);
    let state = catch_up_children_once(&state).await.unwrap();
    source.add_document(1, "text of row 1".to_string()).await;
    let refusal = require_every_row(&state).await.unwrap_err();
    assert!(refusal.contains("stop the writer"), "{refusal}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_leaves_a_row_of_its_primary_open() {
    let mut primary = Shard::start("open-primary").await;
    let mut replica = Shard::start("open-replica").await;
    add_row(&mut primary, 0).await;
    primary.add_document(1, "text of row 1".to_string()).await;
    let cursor = ReplicaCursor {
        primary: primary.addr.clone(),
        replica: replica.addr.clone(),
        wal_generation: 0,
        clock: 0,
    };
    let cursor = sync_once(&cursor).await.unwrap();
    assert_eq!(rows(&replica).await, (0, 0));
    primary.add_vector(1).await;
    sync_once(&cursor).await.unwrap();
    assert_eq!(rows(&replica).await, (2, 2));
    assert_eq!(replica.slot_of_vector(1).await, Some(1));
}
