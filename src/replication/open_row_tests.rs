//! A row whose document is on the source and whose vector is not, met by a
//! reader of the source's log. The source stays able to take the vector.

use super::live_fixture::{empty_reshard, health, Shard};
use super::{catch_up_children_once, health_of, sync_once, LiveReshardState, ReplicaCursor};
use crate::pb::install_snapshot_from_request::Source;
use crate::pb::{
    CommitReplacementsRequest, DeleteDocumentsRequest, FlushRequest, InstallSnapshotFromRequest,
    Replacement,
};
use crate::replication::cutover::require_every_row;

/// Rows of the shard by their vectors and by their documents.
async fn rows(shard: &Shard) -> (u64, u64) {
    let health = health_of(&shard.addr, "shard", Default::default())
        .await
        .unwrap();
    (health.num_vectors, health.document_slots)
}

pub(super) async fn add_row(shard: &mut Shard, row: u64) {
    shard.add_document(row, format!("text of row {row}")).await;
    shard.add_vector(row).await;
}

/// A source with row 0 on its child, and the document of row 1.
async fn an_open_row(name: &str) -> (Shard, Shard, LiveReshardState) {
    let mut source = Shard::start(&format!("{name}-source")).await;
    let child = Shard::start(&format!("{name}-child")).await;
    add_row(&mut source, 0).await;
    let mut state = empty_reshard(&source.addr, &[&child.addr]);
    state.source_log_id = source.log_id().await;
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
        refusal.contains("2 documents and 1 vectors") && refusal.contains("send the vector"),
        "{refusal}"
    );
    source.client.flush(FlushRequest {}).await.unwrap_err();
    source.add_vector(1).await;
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
    let mut state = empty_reshard(&source.addr, &[&child.addr]);
    state.source_log_id = source.log_id().await;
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
        log_id: String::new(),
        log_earlier: Vec::new(),
    };
    let cursor = sync_once(&cursor).await.unwrap();
    assert_eq!(rows(&replica).await, (0, 0));
    primary.add_vector(1).await;
    sync_once(&cursor).await.unwrap();
    assert_eq!(rows(&replica).await, (2, 2));
    assert_eq!(replica.slot_of_vector(1).await, Some(1));
}

/// The writer of a document is gone, and somebody deletes it. The copy gets the vector
/// that stands in for its own from the log, so it goes on beside its primary.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_follows_a_primary_past_a_document_that_was_given_up() {
    let mut primary = Shard::start("given-up-primary").await;
    let mut replica = Shard::start("given-up-replica").await;
    add_row(&mut primary, 0).await;
    primary.add_document(1, "text of row 1".to_string()).await;
    let cursor = ReplicaCursor {
        primary: primary.addr.clone(),
        replica: replica.addr.clone(),
        wal_generation: 0,
        clock: 0,
        log_id: String::new(),
        log_earlier: Vec::new(),
    };
    let cursor = sync_once(&cursor).await.unwrap();
    assert_eq!(rows(&replica).await, (0, 0));
    delete(&mut primary, 1).await;
    add_row(&mut primary, 2).await;
    primary.client.flush(FlushRequest {}).await.unwrap();
    sync_once(&cursor).await.unwrap();
    for shard in [&primary, &replica] {
        assert_eq!(whole_rows(shard).await, (3, 2, 1));
    }
    assert_eq!(replica.slot_of_vector(2).await, Some(2));
}

async fn delete(shard: &mut Shard, row: u64) {
    let request = DeleteDocumentsRequest {
        doc_ids: vec![row],
        expected_wal_generation: None,
    };
    shard.client.delete_documents(request).await.unwrap();
}

/// Rows, live rows and deleted rows of a shard with whole rows alone.
pub(super) async fn whole_rows(shard: &Shard) -> (u64, u64, u64) {
    let health = health(shard).await;
    assert_eq!(health.num_vectors, health.document_slots);
    (health.num_vectors, health.live_docs, health.deleted_docs)
}

/// A round holds rows back to send many at once. A delete or a replacement in the same
/// round is of one of them, so they go first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_that_a_round_holds_go_before_a_delete_or_a_replacement() {
    for (name, replaces) in [("held-delete", false), ("held-replacement", true)] {
        let mut primary = Shard::start(&format!("{name}-primary")).await;
        let replica = Shard::start(&format!("{name}-replica")).await;
        for row in 0..3 {
            add_row(&mut primary, row).await;
        }
        if replaces {
            let request = CommitReplacementsRequest {
                replacements: vec![Replacement {
                    old_doc_id: 1,
                    new_doc_id: 2,
                }],
                expected_wal_generation: None,
            };
            primary.client.commit_replacements(request).await.unwrap();
        } else {
            delete(&mut primary, 1).await;
        }
        add_row(&mut primary, 3).await;
        let cursor = ReplicaCursor {
            primary: primary.addr.clone(),
            replica: replica.addr.clone(),
            wal_generation: 0,
            clock: 0,
            log_id: String::new(),
            log_earlier: Vec::new(),
        };
        sync_once(&cursor).await.expect(name);
        assert_eq!(whole_rows(&replica).await, (4, 3, 1), "{name}");
    }
}

/// The snapshot says how many rows it lacks. The log brings them to a copy
/// of it, and the delete that waits behind the open row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_export_leaves_an_open_row_out_and_says_so() {
    let mut source = Shard::start("export-source").await;
    for row in 0..3 {
        add_row(&mut source, row).await;
    }
    delete(&mut source, 0).await;
    source.client.flush(FlushRequest {}).await.unwrap();
    add_row(&mut source, 3).await;
    source.add_document(4, "text of row 4".to_string()).await;
    delete(&mut source, 1).await;

    let (repository, exported) = source.export("repository").await;
    assert_eq!((exported.vector_rows, exported.document_rows), (3, 3));
    assert_eq!((exported.live_rows, exported.unsealed_rows), (2, 2));
    let end = health(&source).await.wal_high_watermark;
    assert!(exported.wal_high_watermark < end);

    let mut copy = Shard::without_vectors("export-copy").await;
    let request = InstallSnapshotFromRequest {
        source: Some(Source::Directory(repository.display().to_string())),
        ..Default::default()
    };
    copy.client.install_snapshot_from(request).await.unwrap();
    assert_eq!(whole_rows(&copy).await, (3, 2, 1));
    let cursor = ReplicaCursor {
        primary: source.addr.clone(),
        replica: copy.addr.clone(),
        wal_generation: exported.wal_generation,
        clock: exported.wal_high_watermark,
        log_id: exported.wal_log_id.clone(),
        log_earlier: Vec::new(),
    };
    let cursor = sync_once(&cursor).await.unwrap();
    assert_eq!(whole_rows(&copy).await, (3, 2, 1));
    source.add_vector(4).await;
    sync_once(&cursor).await.unwrap();
    assert_eq!(whole_rows(&copy).await, (5, 3, 2));
    assert_eq!(copy.slot_of_vector(4).await, Some(4));

    let (_, exported) = source.export("whole").await;
    assert_eq!((exported.document_rows, exported.live_rows), (5, 3));
    assert_eq!(exported.unsealed_rows, 0);
    assert_eq!(
        exported.wal_high_watermark,
        end + 3,
        "the call, its vector, the seal"
    );
}
