//! Vectors a stop kept in the log, behind a catalog that seals none, came
//! from the model the log names, whatever the next start states.

use super::wal_fence::next_segment_dir;
use super::*;

fn stating(config: &NodeConfig, model: Option<&str>) -> NodeConfig {
    NodeConfig {
        vector_embedding: model.map(|model| crate::harness::embedding(model, DIM)),
        ..config.clone()
    }
}

/// The next start under another model, or none, is refused (naming the
/// log's kept vectors when `kept`); under the shard's own it serves `rows`,
/// each with its vector.
async fn kept_under_their_model(config: &NodeConfig, rows: u64, kept: bool) {
    for model in [Some("model-b"), None] {
        let refused = match NodeServiceImpl::open(stating(config, model), None) {
            Ok(_) => panic!("a start as {model:?} took the kept vectors"),
            Err(refused) => refused,
        };
        let named = model.unwrap_or("no embedding");
        assert!(
            refused.contains(crate::harness::TEST_MODEL)
                && refused.contains(named)
                && (!kept || refused.contains("kept")),
            "{model:?}: {refused}"
        );
    }
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    node.rows_restored().await.unwrap();
    assert_eq!(served_texts(&node).len() as u64, rows);
    let vectors = read_shard(&node.state)
        .index
        .as_ref()
        .map_or(0, VectorIndex::len);
    assert_eq!(vectors as u64, rows);
    drop(node);
}

/// A last flush that fails, as on a full disk, with whole rows and no
/// document waiting for its vector: the log keeps the shard's first vectors.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_last_flush_keeps_the_model_of_its_first_vectors() {
    let (config, node) = wal_shard("kept-model-failed-flush");
    append_rows(&node, "row", 3);
    let taken = next_segment_dir(&config, &node);
    std::fs::create_dir_all(taken.parent().unwrap()).unwrap();
    std::fs::write(&taken, b"in the way").unwrap();
    let last = node.flush_before_exit().await;
    last.flushed.unwrap_err();
    assert_eq!((last.unsealed, last.kept), (3, Ok(())));
    drop(node);
    std::fs::remove_file(&taken).unwrap();
    kept_under_their_model(&config, 3, true).await;
    remove_shard(&config);
}

/// A compaction while the shard's first vectors are only in its log seals
/// them, and records their model with them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compaction_before_the_first_vectors_are_sealed_records_their_model() {
    let (config, node) = wal_shard("kept-model-compaction");
    append_rows(&node, "row", 2);
    let request = tonic::Request::new(crate::pb::CompactShardRequest::default());
    let compacted = crate::pb::node_service_server::NodeService::compact_shard(&node, request);
    assert_eq!(compacted.await.unwrap().into_inner().rows_after, 2);
    let root = segments_root(config.index_path.as_ref().unwrap());
    let manifest = crate::segments::SegmentCatalog::read_manifest(&root)
        .unwrap()
        .unwrap();
    let recorded = manifest.embedding.map(|held| held.decode().unwrap());
    assert_eq!(recorded, config.vector_embedding);
    drop(node);
    kept_under_their_model(&config, 2, false).await;
    remove_shard(&config);
}
