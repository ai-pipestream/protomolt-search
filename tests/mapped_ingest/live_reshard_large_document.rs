//! A live reshard of a source that has just logged a large mapped document.

use super::live_and_replay_reshard::{
    routed_mapped_range, spawn_live_reshard_children, split_mapped_baseline,
};
use super::*;

/// One call logs the document and its vector. The document is larger than
/// the log's write buffer, so it is on disk when the call returns, and the
/// vector is still in the buffer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mapped_row_larger_than_the_log_buffer_reaches_its_child_whole() {
    let (analysis, _mock) = start_mock_analysis().await;
    let root = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("tvmapped_live_large_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("source.tv");
    let config = NodeConfig {
        index_path: Some(path.clone()),
        wal: true,
        wal_buckets: 8,
        ..case_node_config(analysis.clone())
    };
    let (addr, _source) = start_empty_node(config).await;
    seed_calibration(&addr).await;
    let mut source = NodeServiceClient::connect(addr.clone()).await.unwrap();

    let [bind, small, mut large] = routed_mapped_range(0, 2).try_into().unwrap();
    if let Some(ingest_mapped_request::Payload::RoutedDocument(routed)) = &mut large.payload {
        let title = Some("a long case ".repeat(1_100));
        routed.document = CaseDoc { title, ..doc(1) }.encode();
    }
    let sealed = tokio_stream::iter([bind.clone(), small]);
    source.ingest_mapped(sealed).await.unwrap();
    source.flush(FlushRequest {}).await.unwrap();
    let logged = tokio_stream::iter([bind, large]);
    source.ingest_mapped(logged).await.unwrap();

    let baseline = split_mapped_baseline(&path, &root.join("children"), &analysis);
    let images = &baseline.images.children;
    for image in images {
        assert_eq!(image.num_documents, image.num_vectors, "a row in half");
    }
    let (children, _children) = spawn_live_reshard_children(images, &analysis).await;
    let live_source = LiveSource {
        addr,
        hash_lo: 0,
        hash_hi: u64::MAX,
        cutoff: baseline.source_cutoffs[0].clone(),
    };
    let state = initialize_live_reshard(live_source, 1, 2, children);
    let state = catch_up_children_once(&state.await.unwrap()).await.unwrap();
    let rows = state.children.iter();
    let rows = rows.map(|child| child.base_vectors + child.applied_vectors);
    assert_eq!(rows.sum::<u64>(), 2);
    std::fs::remove_dir_all(root).ok();
}
