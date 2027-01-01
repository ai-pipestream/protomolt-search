//! Rows that are still in the log, met by the process itself.

use super::wal_clock::delete_row;
use super::*;
use crate::compaction::segment_staging_hook::{self, Point};
use crate::node::{Closing, WriteMemory};
use crate::pb::node_service_server::NodeService;
use crate::pb::{AddVectorsRequest, CompactShardRequest, GetVectorBackendRequest, HealthRequest};
use crate::snapshot_repository::RepositoryManifest;

/// A started shard with one sealed row, and two more in its log.
async fn shard_with_kept_rows(label: &str) -> (NodeConfig, NodeServiceImpl) {
    shard_that_kept(label, 2, &[]).await
}

/// The same with `rows` in the log, and the deletes of `deleted`.
async fn shard_that_kept(label: &str, rows: u64, deleted: &[u64]) -> (NodeConfig, NodeServiceImpl) {
    shard_that_kept_at(label, 0, rows, deleted).await
}

/// The same with `offset` as the id of its first row. `deleted` are slots.
async fn shard_that_kept_at(
    label: &str,
    offset: u64,
    rows: u64,
    deleted: &[u64],
) -> (NodeConfig, NodeServiceImpl) {
    let (mut config, node) = wal_shard_at(label, offset);
    flush_rows(&node, "sealed", 1);
    append_rows(&node, "kept", rows);
    for row in deleted {
        delete_row(&node, offset + *row);
    }
    let index_path = config.index_path.clone().unwrap();
    let full = |_: &NodeServiceImpl| Err("no space left".into());
    segment_staging_hook::install_at(Point::FlushSynced, index_path, full);
    let last = node.flush_before_exit().await;
    last.flushed.unwrap_err();
    assert_eq!((last.unsealed, last.kept), (rows, Ok(())));
    drop(node);
    config.vocab = true;
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    (config, node)
}

/// What the process tries by itself, and what the shard says to it.
fn own_writes(config: &NodeConfig, node: &NodeServiceImpl) -> Vec<Result<(), Status>> {
    let backend = crate::harness::embedded_backend_request(DIM, 4, &[0.0; DIM], &[1.0; DIM]);
    let vector =
        AddVectorsRequest::vectors_only(vec![0.5; DIM], DIM as u32, crate::harness::TEST_MODEL);
    let document = MaterializedDocument {
        doc: AddDocumentsRequest::default(),
        analyzed: crate::analyzer::analyze_document_native("text", Some(&body_spec())).unwrap(),
        vector: None,
        stable_routing_key: None,
    };
    let binding = crate::postings::StoredBinding::default();
    let repository = shard_dir(config).join("repository");
    let exported = node.export_snapshot_blocking(&repository).unwrap();
    assert!(!read_shard(&node.state).files_current, "they lack rows");
    let manifest = RepositoryManifest::from_pb(&exported.manifest.unwrap()).unwrap();
    let compaction = CompactShardRequest::default();
    let mut guard = write_shard(&node.state);
    let mut refusals = vec![
        node.apply_batch_locked(&mut guard, vector, None).map(drop),
        node.apply_document_locked(&mut guard, document, &mut 0, &mut 0)
            .map(drop),
        node.delete_documents_locked(&mut guard, &[0], None)
            .map(drop),
        node.commit_replacements_locked(&mut guard, &[], None)
            .map(drop),
        NodeServiceImpl::apply_binding_locked(&mut guard, binding).map(drop),
    ];
    drop(guard);
    refusals.extend([
        node.apply_backend_config(backend).map(drop),
        node.install_staged_repository(&repository, &manifest)
            .map(drop),
        node.compact_shard(&compaction).map(drop),
        node.flush_index().map(drop),
    ]);
    refusals
}

/// A call from outside waits for the rows. What the process does by itself
/// is refused, whatever it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_write_goes_before_the_rows() {
    let (config, node) = shard_with_kept_rows("kept-writes").await;
    let refusals = own_writes(&config, &node);
    for (call, refusal) in refusals.into_iter().enumerate() {
        let refusal = refusal.expect_err("nothing goes before the rows");
        assert_eq!(
            refusal.code(),
            tonic::Code::Unavailable,
            "{call}: {refusal}"
        );
    }

    node.rows_restored().await.unwrap();
    delete_row(&node, 1);
    assert_eq!(served_texts(&node), ["sealed0 common", "kept1 common"]);
    drop(node);
    remove_shard(&config);
}

/// One of the rows can lack its vector, and nobody could bring that to a shard
/// that is closed for a move.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_that_moves_is_not_closed_before_its_rows_are_back() {
    let (config, node) = shard_with_kept_rows("kept-move").await;
    let close = || node.close_after_open_rows("it moves");
    assert_eq!(close(), Closing::WaitsForItsRows);
    assert_eq!(node.ingest_fence(), None);
    node.rows_restored().await.unwrap();
    assert_eq!(close(), Closing::Closed);
    assert_eq!(node.fence_of_clients().as_deref(), Some("it moves"));
    drop(node);
    remove_shard(&config);
}

/// A search reads what the shard lacks before it opens its stream, so a write
/// that holds the shard must not hold that up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_the_shard_lacks_is_read_beside_a_write() {
    let (config, node) = shard_with_kept_rows("kept-beside-a-write").await;
    let read_beside_a_write = || {
        let (tell, told) = std::sync::mpsc::channel();
        let write = write_shard(&node.state);
        let reader = node.clone();
        std::thread::spawn(move || tell.send(reader.rows_coming_back()));
        let read = told.recv_timeout(std::time::Duration::from_secs(20));
        drop(write);
        read.expect("the read waited for the write")
    };
    let lacking = crate::pb::RowsComingBack { rows: 2, shards: 1 };
    assert_eq!(read_beside_a_write(), Some(lacking));

    node.rows_restored().await.unwrap();
    assert_eq!(read_beside_a_write(), None);
    drop(node);
    remove_shard(&config);
}

/// The rows come back in steps, and between two of them the tail has a vector
/// for each document. A seal there would end the log at a part of its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_part_of_the_rows_is_sealed_before_the_others_are_back() {
    let rows = 300;
    let (config, node) = shard_that_kept("kept-steps", rows, &[]).await;
    let index_path = config.index_path.clone().unwrap();
    let (tell, told) = std::sync::mpsc::channel();
    let next_step = index_path.clone();
    let runtime = tokio::runtime::Handle::current();
    let first_step = move |node: &NodeServiceImpl| {
        // The vectors are next, and no client is to send them.
        assert!(node.open_rows().is_some());
        let health = node.health(tonic::Request::new(HealthRequest {}));
        let health = runtime.block_on(health).unwrap().into_inner();
        assert_eq!(health.open_rows, None);
        segment_staging_hook::install_at(Point::ShardAwaited, next_step, move |node| {
            let back = physical_rows(&read_shard(&node.state));
            // Nobody who looks for something to seal finds this tail.
            assert_eq!(node.sealer.sealable_bytes(), None);
            node.flush_whole_rows().unwrap();
            tell.send((back, node.immutable_segments())).unwrap();
            Ok(())
        });
        Ok(())
    };
    segment_staging_hook::install_at(Point::DocumentsBack, index_path, first_step);
    node.rows_restored().await.unwrap();
    let (back, segments) = told.recv().unwrap();
    assert!(1 < back && back < 1 + rows, "{back} rows were back");
    assert_eq!(segments, 1);
    assert!(node.sealer.sealable_bytes().is_some(), "all are back");
    node.flush_index().unwrap();
    drop(node);
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    assert_eq!(physical_rows(&read_shard(&node.state)), 1 + rows);
    drop(node);
    remove_shard(&config);
}

/// A start under a limit below what the log keeps: the rows are the shard's
/// already, so they come back whatever the limit says. They count, and the
/// next write has them written out before it goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_come_back_past_the_write_memory_limit() {
    let (mut config, node) = shard_that_kept("kept-limit", 300, &[]).await;
    drop(node);
    config.write_memory = WriteMemory::with_limit(1_000);
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    node.rows_restored().await.unwrap();
    assert_eq!(physical_rows(&read_shard(&node.state)), 301);
    let held = config.write_memory.usage();
    assert!(held.unsealed_bytes > held.limit_bytes, "{held:?}");
    assert_eq!(node.immutable_segments(), 1);

    node.write_room().await.unwrap();
    let held = config.write_memory.usage();
    assert_eq!(
        (held.unsealed_bytes, held.early_seals, held.refused),
        (0, 1, 0)
    );
    assert_eq!(node.immutable_segments(), 2);
    drop(node);
    remove_shard(&config);
}

/// While one shard takes its rows back, they keep the node past its limit. A
/// write to another shard is refused with that reason, and gets in afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_beside_rows_that_come_back_is_refused_for_them() {
    let (mut config, node) = shard_that_kept("kept-crowds", 300, &[]).await;
    drop(node);
    config.write_memory = WriteMemory::with_limit(1_000);
    let mut beside = shard_config("kept-beside", 0);
    beside.write_memory = config.write_memory.clone();
    let beside = NodeServiceImpl::new(Some(fresh_index()), beside);
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    let (tell, reached) = tokio::sync::oneshot::channel();
    let (go_on, wait) = std::sync::mpsc::channel::<()>();
    let index_path = config.index_path.clone().unwrap();
    segment_staging_hook::install_at(Point::DocumentsBack, index_path, move |_| {
        tell.send(()).unwrap();
        wait.recv().unwrap();
        Ok(())
    });
    let restoring = tokio::spawn({
        let node = node.clone();
        async move { node.rows_restored().await }
    });
    reached.await.unwrap();

    let refusal = beside.write_room().await.unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::ResourceExhausted);
    let message = refusal.message();
    assert!(message.contains("1 of its shards still take back 300 rows"));
    assert!(!message.contains("wait for the vectors"), "{message}");

    go_on.send(()).unwrap();
    restoring.await.unwrap().unwrap();
    beside.write_room().await.unwrap();
    let beside = beside.config.clone();
    drop(node);
    remove_shard(&config);
    remove_shard(&beside);
}

/// Nobody holds the seals off while the rows come back, so they can be sealed
/// right behind the last flush of an export, which wrote down the deletes of
/// the rows before them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_export_has_the_deletes_of_rows_that_were_sealed_behind_its_flush() {
    let (config, node) = shard_that_kept("kept-deletes", 2, &[2]).await;
    let index_path = config.index_path.clone().unwrap();
    let runtime = tokio::runtime::Handle::current();
    segment_staging_hook::install_at(Point::ExportFlushed, index_path, move |node| {
        let restored = runtime.block_on(node.rows_restored());
        let sealed = restored.and_then(|()| node.seal_tail());
        assert!(sealed.map_err(|status| status.to_string())?);
        Ok(())
    });
    let (exporting, repository) = (node.clone(), shard_dir(&config).join("repository"));
    let export = move || {
        let exported = exporting.export_snapshot_blocking(&repository).unwrap();
        let live_docs = repository.join("live-docs.bin");
        (
            exported.manifest.unwrap(),
            std::fs::read(live_docs).unwrap(),
        )
    };
    let (manifest, live_docs) = tokio::task::spawn_blocking(export).await.unwrap();
    assert_eq!((manifest.document_rows, manifest.live_rows), (3, 2));
    node.flush_index().unwrap();
    let flushed = std::fs::read(live_docs_sidecar_path(config.index_path.as_ref().unwrap()));
    assert_eq!(live_docs, flushed.unwrap());
    drop(node);
    remove_shard(&config);
}

/// The process that took the documents has counted their terms.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_vocabulary_counts_no_document_twice() {
    let (config, node) = shard_with_kept_rows("kept-vocabulary").await;
    node.rows_restored().await.unwrap();
    assert_eq!(served_texts(&node).len(), 3);
    let counted = || node.vocab.as_ref().unwrap().window_documents();
    assert_eq!(counted(), 0);
    let next = IngestDoc {
        req: AddDocumentsRequest {
            text: "next".into(),
            analysis: Some(body_spec()),
            ..Default::default()
        },
        vector: None,
        stable_routing_key: None,
        logged: false,
    };
    let mut next = IngestSource::Kept([next].into());
    node.run_ingest_source(
        NATIVE_ANALYSIS_BACKEND,
        &mut next,
        crate::wal::CallRows::default(),
    )
    .await
    .unwrap();
    assert_eq!(counted(), 1);
    drop(node);
    remove_shard(&config);
}

/// `Health` counts the rows in the log from the first moment, so it has to
/// count their deletes too. A split asks it whether a shard has any.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deleted_row_in_the_log_counts_as_deleted() {
    for offset in [0, 100] {
        let (config, node) = shard_that_kept_at("kept-counts", offset, 2, &[2]).await;
        for restored in [false, true] {
            if restored {
                node.rows_restored().await.unwrap();
            }
            let request = tonic::Request::new(HealthRequest {});
            let health = node.health(request).await.unwrap().into_inner();
            let request = tonic::Request::new(GetVectorBackendRequest::default());
            let backend = node.get_vector_backend(request).await.unwrap().into_inner();
            let counts = (health.live_docs, health.deleted_docs, backend.deleted_docs);
            assert_eq!(counts, (2, 1, 1), "offset {offset}, restored {restored}");
        }
        drop(node);
        remove_shard(&config);
    }
}

/// Rows that come back from the log have the keys they were sent with, those with a
/// vector and no document too, before and after they seal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_back_from_the_log_have_their_routing_keys() {
    let keys = [Some(b"first".to_vec()), None, Some(b"third".to_vec())];
    for documents in [true, false] {
        let config = shard_config("kept-keys", 0);
        let node = NodeServiceImpl::new(Some(fresh_index()), config.clone());
        for (row, key) in (0u64..).zip(&keys) {
            let vector = crate::harness::unit_vectors(1, DIM, row);
            if documents {
                let text = format!("row{row} common");
                append_keyed_row(&node, text, Some(vector), key.clone()).unwrap();
            } else {
                let model = crate::harness::TEST_MODEL;
                let batch = AddVectorsRequest::vectors_only(vector, DIM as u32, model);
                node.apply_batch(batch, key.clone()).unwrap();
            }
        }
        let index_path = config.index_path.clone().unwrap();
        let full = |_: &NodeServiceImpl| Err("no space left".into());
        segment_staging_hook::install_at(Point::FlushSynced, index_path, full);
        assert_eq!(node.flush_before_exit().await.kept, Ok(()));
        drop(node);
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        node.rows_restored().await.unwrap();
        for sealed in [false, true] {
            if sealed {
                node.flush_index().unwrap();
            }
            let guard = read_shard(&node.state);
            let shard = guard.bm25.as_ref().unwrap();
            for (row, key) in (0..).zip(&keys) {
                let held = shard.routing_key(row);
                assert_eq!(held, key.as_deref(), "{documents} {sealed} row {row}");
            }
        }
        drop(node);
        remove_shard(&config);
    }
}

/// A log of an earlier version can name one key with a row's document and another
/// with its vector. The row keeps the first then, and only a client is refused.
#[test]
fn a_row_keeps_its_first_routing_key_when_its_log_names_two() {
    let (config, node) = wal_shard_at("two-keys", 0);
    append_keyed_row(&node, "row0 common".into(), None, Some(b"first".to_vec())).unwrap();
    let model = crate::harness::TEST_MODEL;
    let batch = AddVectorsRequest::vectors_only(vec![0.5; DIM], DIM as u32, model);
    let other = || Some(b"other".to_vec());
    let refused = node.apply_batch(batch.clone(), other()).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{refused}");
    let mut guard = write_shard(&node.state);
    node.apply_batch_locked(&mut guard, batch, other()).unwrap();
    let held = guard.bm25.as_ref().unwrap().routing_key(0);
    assert_eq!(held, Some(b"first".as_slice()));
    drop(guard);
    drop(node);
    remove_shard(&config);
}
