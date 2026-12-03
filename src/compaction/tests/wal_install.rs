//! What a compaction with a WAL leaves when the directory sync of its commit
//! marker fails once the marker's rename has landed.

use super::walless_fixture::{served_texts, unpublished_outputs};
use super::*;

/// A shard with a log over a fresh segment catalog, served in-process, with
/// rows `row0`..`row{rows - 1}` flushed. Returns the configuration the shard
/// reopens with.
fn wal_shard(label: &str, rows: u64) -> (NodeConfig, NodeServiceImpl) {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "psearch-wal-install-{label}-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let sample = crate::harness::unit_vectors(32, 64, 19);
    let backend = VectorIndex::fit_backend_config(EMBEDDED_TURBOVEC, 64, 4, &sample).unwrap();
    let config = NodeConfig {
        index_path: Some(dir.join("shard.vector")),
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        wal: true,
        ..Default::default()
    };
    let index = VectorIndex::from_backend_config(64, &backend).unwrap();
    let node = NodeServiceImpl::new(Some(index), config.clone());
    append_and_flush(&node, "row", rows);
    (config, node)
}

/// Append rows `{prefix}0`.. with their vectors, then flush, which seals
/// them into a segment and publishes it. Runs on a blocking thread.
fn append_and_flush(node: &NodeServiceImpl, prefix: &str, rows: u64) {
    let spec = body_spec();
    let handle = tokio::runtime::Handle::current();
    for i in 0..rows {
        let text = format!("{prefix}{i} common");
        let analyzed = handle
            .block_on(crate::analyzer::analyze_document(
                NATIVE_ANALYSIS_BACKEND,
                &text,
                Some(&spec),
            ))
            .unwrap();
        let document = crate::node::MaterializedDocument {
            doc: AddDocumentsRequest {
                text,
                analysis: Some(spec.clone()),
                ..Default::default()
            },
            analyzed,
            vector: Some(crate::harness::unit_vectors(1, 64, 100 + i)),
            stable_routing_key: None,
        };
        let mut guard = crate::node::write_shard(&node.state);
        node.apply_document_locked(&mut guard, document, &mut 0, &mut 0)
            .unwrap();
    }
    node.flush_index().unwrap();
}

/// Compact on this thread; with `fail_marker_sync` the directory sync of
/// the marker fails once its rename has landed.
fn compact(node: &NodeServiceImpl, fail_marker_sync: bool) -> Result<CompactShardResponse, Status> {
    use super::super::recovery::FAIL_MARKER_SYNC;
    FAIL_MARKER_SYNC.with(|fail| fail.set(fail_marker_sync));
    let result = node.compact_shard(&CompactShardRequest::default());
    FAIL_MARKER_SYNC.with(|fail| fail.set(false));
    result
}

fn texts(prefixes: &[(&str, u64)]) -> Vec<String> {
    prefixes
        .iter()
        .flat_map(|&(prefix, rows)| (0..rows).map(move |i| format!("{prefix}{i} common")))
        .collect()
}

/// The marker's rename landed and its directory sync failed. The run rolls
/// the marker back at once, while the cutover still holds every fence: left
/// on disk, the next open would restore the manifest copy it names over every
/// seal made since, and the log would then be cut back to that copy's rows.
/// The live generation and the published set stay as they were, the staged
/// outputs are removed, and the work directory stays, as after any failed run
/// with a WAL. Seals made after the failed run survive a reopen, and the next
/// compaction runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wal_marker_whose_sync_fails_rolls_back_before_later_seals() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("marker-sync-fails", 6);
        let index_path = config.index_path.clone().unwrap();
        let manifest = SegmentCatalog::manifest_path(&crate::node::segments_root(&index_path));
        let before = std::fs::read(&manifest).unwrap();

        let status = compact(&node, true).unwrap_err();
        assert_eq!(status.code(), tonic::Code::Internal, "{status}");
        assert!(
            status.message().contains("write the compaction marker")
                && status.message().contains("injected directory sync failure"),
            "{status}"
        );
        assert!(!marker_path(&index_path).exists());
        assert_eq!(std::fs::read(&manifest).unwrap(), before);
        assert_eq!(unpublished_outputs(&index_path), Vec::<String>::new());
        assert!(!wal::gen_dir(&wal::wal_dir(&index_path), 1).exists());
        let generation = crate::node::read_shard(&node.state)
            .wal
            .as_ref()
            .map(WalWriter::generation);
        assert_eq!(generation, Some(0));
        assert!(default_work_dir(&index_path).exists());
        assert_eq!(served_texts(&node), texts(&[("row", 6)]));
        std::fs::remove_dir_all(default_work_dir(&index_path)).unwrap();

        append_and_flush(&node, "later", 3);
        let all = texts(&[("row", 6), ("later", 3)]);
        assert_eq!(served_texts(&node), all);
        drop(node);
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node), all);
        let response = compact(&node, false).unwrap();
        assert_eq!((response.rows_before, response.rows_after), (9, 9));
        // The compacted generation orders rows by bucket, not by arrival.
        let mut compacted = served_texts(&node);
        compacted.sort();
        let mut all = all;
        all.sort();
        assert_eq!(compacted, all);
        drop(node);
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    })
    .await
    .unwrap();
}
