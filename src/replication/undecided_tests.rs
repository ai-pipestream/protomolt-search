//! Documents behind rows with vectors, of which the log says only later
//! whether a vector follows.

use super::live_fixture::Shard;
use super::sync::sync_within;
use super::{health_of, sync_once, ReplicaCursor};
use crate::pb::FlushRequest;

async fn pair(name: &str) -> (Shard, Shard, ReplicaCursor) {
    let primary = Shard::start(&format!("{name}-primary")).await;
    let replica = Shard::start(&format!("{name}-replica")).await;
    let cursor = ReplicaCursor {
        primary: primary.addr.clone(),
        replica: replica.addr.clone(),
        wal_generation: 0,
        clock: 0,
    };
    (primary, replica, cursor)
}

async fn documents(shard: &mut Shard, rows: std::ops::Range<u64>) {
    for row in rows {
        shard.add_document(row, format!("text of row {row}")).await;
    }
}

async fn whole(shard: &mut Shard, rows: std::ops::Range<u64>) {
    documents(shard, rows.clone()).await;
    for row in rows {
        shard.add_vector(row).await;
    }
}

async fn flush(shard: &mut Shard) {
    shard.client.flush(FlushRequest {}).await.unwrap();
}

/// Rows by their vectors and by their documents.
async fn rows(shard: &Shard) -> (u64, u64) {
    let health = health_of(&shard.addr, "shard").await.unwrap();
    (health.num_vectors, health.document_slots)
}

/// More documents wait than a replica may hold back. Their vectors still
/// find them, before and behind the seal that this costs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vectors_find_their_documents_past_the_bound() {
    let (mut primary, mut replica, cursor) = pair("undecided-bound").await;
    whole(&mut primary, 0..1).await;
    whole(&mut primary, 1..4).await;
    whole(&mut primary, 4..5).await;
    sync_within(&cursor, 0).await.unwrap();
    assert_eq!(rows(&replica).await, (5, 5));
    for row in 0..5 {
        assert_eq!(replica.slot_of_vector(row).await, Some(row));
    }
}

/// The attempt before this one stopped behind a document, which was alone
/// or had its vector still to come.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_goes_on_behind_a_document_of_an_earlier_attempt() {
    for sealed_before in [true, false] {
        let name = format!("undecided-retry-{sealed_before}");
        let (mut primary, mut replica, cursor) = pair(&name).await;
        whole(&mut primary, 0..1).await;
        whole(&mut replica, 0..1).await;
        if sealed_before {
            flush(&mut primary).await;
            flush(&mut replica).await;
            documents(&mut primary, 1..2).await;
        } else {
            whole(&mut primary, 1..2).await;
            flush(&mut primary).await;
        }
        documents(&mut replica, 1..2).await;
        documents(&mut primary, 2..4).await;
        flush(&mut primary).await;
        let synced = sync_once(&cursor).await;
        synced.unwrap_or_else(|refused| panic!("sealed before: {sealed_before}: {refused}"));
        assert_eq!(rows(&replica).await, rows(&primary).await);
        assert_eq!(rows(&replica).await.1, 4);
    }
}
