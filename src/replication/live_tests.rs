//! Rounds over a log given record by record: where the recorded state stands.

use super::*;
use crate::pb::wal::FlushMarker;
use crate::pb::FlushRequest;
use crate::replication::cutover::require_every_row;
use crate::replication::live_fixture::{
    a_row_for_each_child, document, empty_reshard, key, vector, Shard,
};

fn add_document(row: u64) -> wal_record::Op {
    wal_record::Op::AddDocuments(LoggedAddDocuments {
        first_id: row,
        documents: vec![document(format!("text of row {row}"))],
        stable_routing_keys: vec![key(row)],
        ..Default::default()
    })
}

fn add_vector(row: u64) -> wal_record::Op {
    wal_record::Op::AddVectors(LoggedAddVectors {
        first_id: row,
        batch: Some(vector(row)),
        stable_routing_keys: vec![key(row)],
    })
}

fn sealed(rows: u64) -> wal_record::Op {
    wal_record::Op::Flush(FlushMarker { sealed_rows: rows })
}

/// One round of `records` from a source of `rows` rows. Their clocks follow
/// the state's.
async fn round(
    state: &LiveReshardState,
    records: Vec<wal_record::Op>,
    rows: u64,
) -> Result<LiveReshardState, String> {
    let mut tail = LiveTail::open(state).await?;
    let mut clock = state.source_clock;
    for op in records {
        clock += 1;
        let op = Some(op);
        let record = WalRecord {
            clock,
            op,
            ..Default::default()
        };
        tail.apply(record).await?;
    }
    let scoring = health_of(&state.children[0].addr, "child").await?;
    let prefix = LivePrefix {
        vectors: rows,
        documents: rows,
        scoring: scoring.scoring_fingerprint,
        slot_offset: 0,
    };
    tail.finish(clock, &prefix).await?;
    Ok(tail.updated)
}

/// The rows a child is recorded with, by their vectors and their documents,
/// and the clock.
fn recorded(state: &LiveReshardState) -> (u64, u64, u64) {
    let child = &state.children[0];
    let clock = state.source_clock;
    (child.applied_vectors, child.applied_documents, clock)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_round_is_recorded_up_to_the_last_whole_row() {
    let mut child = Shard::start("recorded").await;
    let state = empty_reshard("unused", &[&child.addr]);
    // The vector of row 1 has not come, so the round stands before the row.
    let half = vec![add_document(0), add_vector(0), sealed(1), add_document(1)];
    let state = round(&state, half, 2).await.unwrap();
    assert_eq!(recorded(&state), (1, 1, 3));
    // Whole rows are recorded although the source has not sealed them.
    let whole = vec![add_document(1), add_vector(1)];
    let state = round(&state, whole, 2).await.unwrap();
    assert_eq!(recorded(&state), (2, 2, 5));
    // The documents of rows 2 and 3 came together. The child has row 2 and
    // the state does not, so the next round passes over it.
    let documents = [add_document(2), add_document(3)];
    let first = documents.iter().cloned().chain([add_vector(2)]).collect();
    let state = round(&state, first, 4).await.unwrap();
    assert_eq!(recorded(&state), (2, 2, 5));
    let rest = documents
        .into_iter()
        .chain([add_vector(2), add_vector(3), sealed(4)])
        .collect();
    let state = round(&state, rest, 4).await.unwrap();
    assert_eq!(recorded(&state), (4, 4, 10));
    for row in 0..4 {
        assert_eq!(child.slot_of_vector(row).await, Some(row));
    }
}

/// The two parts of a row have one id on the source and one key, so they
/// have one child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_vector_that_is_not_of_the_waiting_document_is_refused() {
    let child = Shard::start("mismatch").await;
    let state = empty_reshard("unused", &[&child.addr]);
    let records = vec![add_document(0), add_vector(1)];
    let refusal = round(&state, records, 2).await.unwrap_err();
    assert!(
        refusal.contains("document at id 0") && refusal.contains("is at id 1"),
        "{refusal}"
    );
}

/// Both keys route to the one child. It would log the two parts of the row
/// under different keys, and no reshard of the child could place the row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_whose_parts_have_different_keys_is_refused() {
    let child = Shard::start("two-keys").await;
    let state = empty_reshard("unused", &[&child.addr]);
    let vector_of_another_key = wal_record::Op::AddVectors(LoggedAddVectors {
        first_id: 0,
        batch: Some(vector(0)),
        stable_routing_keys: vec![key(1)],
    });
    let records = vec![add_document(0), vector_of_another_key];
    let refusal = round(&state, records, 1).await.unwrap_err();
    assert!(
        refusal.contains("the vector at id 0") && refusal.contains("different stable keys"),
        "{refusal}"
    );
    let health = health_of(&child.addr, "child").await.unwrap();
    assert_eq!((health.num_vectors, health.document_slots), (0, 0));
}

/// Here no other row shows it: each child gets a row of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_whose_parts_go_to_two_children_is_refused() {
    let first = Shard::start("apart-first").await;
    let second = Shard::start("apart-second").await;
    let state = empty_reshard("unused", &[&first.addr, &second.addr]);
    let [row, other] = a_row_for_each_child();
    let vector_elsewhere = wal_record::Op::AddVectors(LoggedAddVectors {
        first_id: row,
        batch: Some(vector(row)),
        stable_routing_keys: vec![key(other)],
    });
    let records = vec![add_document(row), vector_elsewhere, sealed(row + 1)];
    let refusal = round(&state, records, 1).await.unwrap_err();
    assert!(refusal.contains("source 1 rows, children 2"), "{refusal}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_with_fewer_rows_than_recorded_is_refused() {
    let child = Shard::start("behind").await;
    let mut state = empty_reshard("unused", &[&child.addr]);
    state.children[0].applied_documents = 1;
    let refusal = round(&state, Vec::new(), 1).await.unwrap_err();
    assert!(refusal.contains("is behind its durable"), "{refusal}");
}

/// The freeze of a cutover does not stop a writer that goes to the source
/// itself. A flush there alone changes no row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cutover_needs_every_row_of_the_source() {
    let mut source = Shard::start("every-row-source").await;
    let child = Shard::start("every-row-child").await;
    source.add_document(0, "a row".to_string()).await;
    source.add_vector(0).await;
    let state = empty_reshard(&source.addr, &[&child.addr]);
    let state = catch_up_children_once(&state).await.unwrap();
    require_every_row(&state).await.unwrap();
    source.client.flush(FlushRequest {}).await.unwrap();
    require_every_row(&state).await.unwrap();
    source.add_vector(1).await;
    let refusal = require_every_row(&state).await.unwrap_err();
    assert!(
        refusal.contains("was written to during the cutover"),
        "{refusal}"
    );
}
