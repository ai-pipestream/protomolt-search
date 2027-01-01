//! The record of the model a compacted catalog's vectors came from.

use super::*;

/// A catalog whose binding names no vector field records the model of its
/// vectors itself, and its compaction keeps that record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compaction_keeps_the_model_no_binding_names() {
    let (analysis, _mock) = start_mock_analysis().await;
    let dir = tempdir("keeps-model");
    let index_path = dir.join("shard.tv");
    let unbound_vectors = StoredBinding {
        vector_binding: Vec::new(),
        ..binding()
    };
    let catalog = SegmentCatalog::open(segments_root(&index_path)).unwrap();
    catalog.publish_binding(&unbound_vectors).unwrap();
    drop(catalog);
    let (addr, handle) = start_opened_node(config(index_path.clone(), &analysis)).await;
    seed(&addr, 200).await;
    let model = pipestream_search::harness::test_embedding(DIM);
    let recorded = |what: &str| {
        let held = read_manifest(&index_path).embedding;
        let held = held.unwrap_or_else(|| panic!("{what} records no model"));
        assert_eq!(Some(held.decode().unwrap()), model, "{what}");
    };
    recorded("the catalog");
    compact(&addr, partition_request()).await.unwrap();
    recorded("the compacted catalog");
    handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
