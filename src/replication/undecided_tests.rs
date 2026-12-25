//! Documents behind rows with vectors, of which the log says only later
//! whether a vector follows.

use prost::Message;

use super::live_fixture::{document, health, key, vector, Shard};
use super::sync::{sync_within, ReplicaWriter};
use super::{client, health_of, sync_once, ReplicaCursor};
use crate::pb::wal::{
    wal_record, FlushMarker, LoggedAddDocuments, LoggedAddVectors, LoggedDeleteDocument, WalRecord,
};
use crate::pb::{FlushRequest, ReadWalResponse};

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

fn document_record(row: u64) -> wal_record::Op {
    wal_record::Op::AddDocuments(LoggedAddDocuments {
        first_id: row,
        documents: vec![document(format!("text of row {row}"))],
        stable_routing_keys: vec![key(row)],
        ..Default::default()
    })
}

fn vector_record(row: u64) -> wal_record::Op {
    wal_record::Op::AddVectors(LoggedAddVectors {
        first_id: row,
        batch: Some(vector(row)),
        stable_routing_keys: vec![key(row)],
    })
}

/// One attempt over a log with `records`, up to the seal of the replica.
async fn attempt(shard: &Shard, records: Vec<wal_record::Op>, max: usize) -> Result<(), String> {
    let record = |op| WalRecord {
        op: Some(op),
        ..Default::default()
    };
    let mut frames: Vec<_> = records
        .into_iter()
        .map(|op| ReadWalResponse {
            record: record(op).encode_to_vec(),
            ..Default::default()
        })
        .collect();
    frames.push(ReadWalResponse {
        completed: true,
        ..Default::default()
    });
    let target = health(shard).await;
    let mut writer = ReplicaWriter::new(client(&shard.addr).unwrap(), target, max);
    let stream = tokio_stream::iter(frames.into_iter().map(Ok));
    writer.apply_stream(stream, 0, 0).await?;
    writer.flush().await
}

/// A primary of an older version hands out a document before its vector.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_end_of_the_log_does_not_lock_a_vector_out() {
    for max in [usize::MAX, 0] {
        let mut replica = Shard::start(&format!("undecided-older-{}", max == 0)).await;
        let whole = || vec![document_record(0), vector_record(0), document_record(1)];
        let refused = attempt(&replica, whole(), max).await.unwrap_err();
        assert!(refused.contains("vector may still come"), "{refused}");
        let mut later = whole();
        later.push(vector_record(1));
        attempt(&replica, later, max).await.unwrap();
        assert_eq!(rows(&replica).await, (2, 2));
        for row in 0..2 {
            assert_eq!(replica.slot_of_vector(row).await, Some(row));
        }
    }
}

/// The first attempt got the document of row 1 to the replica past the
/// limit. The second finds it there and still knows nothing of its vector.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_document_found_on_the_replica_waits_for_its_vector_too() {
    for alone in [false, true] {
        let mut replica = Shard::start(&format!("undecided-found-{alone}")).await;
        let mut log = vec![
            document_record(0),
            vector_record(0),
            document_record(1),
            wal_record::Op::DeleteDocument(LoggedDeleteDocument { doc_id: 0 }),
        ];
        for max in [0, usize::MAX, 0] {
            let refused = attempt(&replica, log.clone(), max).await.unwrap_err();
            assert!(refused.contains("vector may still come"), "{refused}");
        }
        if alone {
            log.push(wal_record::Op::Flush(FlushMarker { sealed_rows: 2 }));
            log.push(document_record(2));
            // Repeated, as after a stop before the replica was recorded.
            attempt(&replica, log.clone(), 0).await.unwrap();
        } else {
            log.push(vector_record(1));
        }
        attempt(&replica, log, usize::MAX).await.unwrap();
        let documents = if alone { 3 } else { 2 };
        assert_eq!(rows(&replica).await, (documents, documents));
        let vector = replica.slot_of_vector(1).await;
        assert_eq!(vector, (!alone).then_some(1));
    }
}
