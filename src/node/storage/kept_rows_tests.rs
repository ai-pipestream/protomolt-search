//! Rows that are still in the log, met by the process itself.

use super::wal_clock::delete_row;
use super::*;
use crate::compaction::segment_staging_hook::{self, Point};
use crate::pb::{AddVectorsRequest, CompactShardRequest};
use crate::snapshot_repository::RepositoryManifest;

/// A started shard with one sealed row, and two more in its log.
async fn shard_with_kept_rows(label: &str) -> (NodeConfig, NodeServiceImpl) {
    let (mut config, node) = wal_shard(label);
    flush_rows(&node, "sealed", 1);
    append_rows(&node, "kept", 2);
    let index_path = config.index_path.clone().unwrap();
    let full = |_: &NodeServiceImpl| Err("no space left".into());
    segment_staging_hook::install_at(Point::FlushSynced, index_path, full);
    let last = node.flush_before_exit().await;
    last.flushed.unwrap_err();
    assert_eq!((last.unsealed, last.kept), (2, Ok(())));
    drop(node);
    config.vocab = true;
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    (config, node)
}

/// What the process tries by itself, and what the shard says to it.
fn own_writes(config: &NodeConfig, node: &NodeServiceImpl) -> Vec<Result<(), Status>> {
    let backend = crate::harness::embedded_backend_request(DIM, 4, &[0.0; DIM], &[1.0; DIM]);
    let vector = AddVectorsRequest::vectors_only(vec![0.5; DIM], DIM as u32);
    let document = MaterializedDocument {
        doc: AddDocumentsRequest::default(),
        analyzed: crate::analyzer::analyze_document_native("text", Some(&body_spec())).unwrap(),
        vector: None,
        stable_routing_key: None,
    };
    let binding = crate::postings::StoredBinding::default();
    let repository = shard_dir(config).join("repository");
    let exported = node.export_snapshot_blocking(&repository).unwrap();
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
    node.run_ingest_source(NATIVE_ANALYSIS_BACKEND, &mut next)
        .await
        .unwrap();
    assert_eq!(counted(), 1);
    drop(node);
    remove_shard(&config);
}
