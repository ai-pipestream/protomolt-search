//! A live reshard whose source is bound after the baseline was cut: the
//! binding reaches every child through the tail.

use super::live_and_replay_reshard::{
    routed_mapped_range, spawn_live_reshard_children, split_mapped_baseline,
};
use super::*;

/// Whether the child serving at `addr` already holds exactly the Case
/// binding, as its own `ApplyWalBinding` answers.
async fn already_bound(addr: &str) -> bool {
    let binding = expected_binding();
    let request = pipestream_search::pb::ApplyWalBindingRequest {
        collection: String::new(),
        plan_fingerprint: binding.plan_fingerprint,
        body_path: binding.body_path,
        materialize_sha: binding.materialize_sha,
        analysis_sha: binding.analysis_sha,
        analysis_contract: binding.analysis_contract,
        vector_binding: binding.vector_binding,
        index_contract: binding.index_contract,
    };
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let response = client.apply_wal_binding(request).await;
    response
        .unwrap_or_else(|error| panic!("child {addr} refuses the source's binding: {error}"))
        .into_inner()
        .already_bound
}

/// The binding in the WAL of the shard at `index_path`.
fn logged_binding(
    index_path: &std::path::Path,
) -> Option<pipestream_search::postings::StoredBinding> {
    let generation = resolve_gen(&pipestream_search::wal::wal_dir(index_path)).unwrap();
    pipestream_search::reshard::read_generation_binding(&generation).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bind_after_the_baseline_reaches_every_child_through_the_tail() {
    let (analysis, _mock) = start_mock_analysis().await;
    let root = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("tvmapped_live_late_bind_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let source_path = root.join("source.tv");
    let (source, source_handle) = start_empty_node(NodeConfig {
        index_path: Some(source_path.clone()),
        wal: true,
        wal_buckets: 8,
        ..case_node_config(analysis.clone())
    })
    .await;
    seed_calibration(&source).await;
    let mut source_client = NodeServiceClient::connect(source.clone()).await.unwrap();
    source_client.flush(FlushRequest {}).await.unwrap();

    // The baseline is cut on the empty, unbound source: its Bind record
    // and every row come after the cutoff.
    let baseline = split_mapped_baseline(&source_path, &root.join("children"), &analysis);
    let (children, child_handles) =
        spawn_live_reshard_children(&baseline.images.children, &analysis).await;
    let live_source = LiveSource {
        addr: source.clone(),
        hash_lo: 0,
        hash_hi: u64::MAX,
        cutoff: baseline.source_cutoffs[0],
    };
    let state = initialize_live_reshard(live_source, 1, 2, children)
        .await
        .unwrap();
    assert_eq!(logged_binding(&source_path), None);
    source_client
        .ingest_mapped(tokio_stream::iter(routed_mapped_range(0, 6)))
        .await
        .unwrap();

    let tailed = catch_up_children_once(&state).await.unwrap();
    assert!(tailed.source_clock > state.source_clock);
    assert_eq!(logged_binding(&source_path), Some(expected_binding()));
    let rows: u64 = tailed.children.iter().map(|c| c.applied_documents).sum();
    assert_eq!(rows, 6);
    // Bound, rows routed there or not: each child is a primary next.
    for (child, image) in tailed.children.iter().zip(&baseline.images.children) {
        assert_eq!(
            logged_binding(&image.vector_path),
            Some(expected_binding()),
            "child {} with {} rows",
            child.addr,
            child.applied_documents
        );
        assert!(already_bound(&child.addr).await, "child {}", child.addr);
    }
    // The cursor of that tail was never written: the retry starts over,
    // finds the children bound and their rows in place, and agrees.
    let retried = catch_up_children_once(&state).await.unwrap();
    assert_eq!(retried, tailed);
    for handle in std::iter::once(source_handle).chain(child_handles) {
        handle.abort();
    }
    std::fs::remove_dir_all(root).ok();
}
