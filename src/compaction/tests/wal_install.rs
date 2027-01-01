//! What a compaction with a WAL leaves when writing its commit marker fails
//! once the cutover holds its fences.

use super::walless_fixture::{served_texts, temp_shard_dir, unpublished_outputs};
use super::*;

/// A shard with a log over a fresh, empty segment catalog, served
/// in-process. Returns the configuration it reopens with.
pub(super) fn wal_shard(label: &str) -> (NodeConfig, NodeServiceImpl) {
    wal_shard_under(label, crate::node::WriteMemory::default())
}

/// [`wal_shard`] with a write memory limit of its own.
pub(super) fn wal_shard_under(
    label: &str,
    write_memory: crate::node::WriteMemory,
) -> (NodeConfig, NodeServiceImpl) {
    let dir = temp_shard_dir(&format!("wal-install-{label}"));
    let sample = crate::harness::unit_vectors(32, 64, 19);
    let backend = VectorIndex::fit_backend_config(EMBEDDED_TURBOVEC, 64, 4, &sample).unwrap();
    let config = NodeConfig {
        index_path: Some(dir.join("shard.vector")),
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        wal: true,
        write_memory,
        vector_embedding: crate::harness::test_embedding(64),
        ..Default::default()
    };
    let index = VectorIndex::from_backend_config(64, &backend).unwrap();
    let node = NodeServiceImpl::new(Some(index), config.clone());
    (config, node)
}

/// Append rows `{prefix}0`.. with their vectors to the tail.
pub(super) fn append_rows(node: &NodeServiceImpl, prefix: &str, rows: u64) {
    let spec = body_spec();
    for i in 0..rows {
        let text = format!("{prefix}{i} common");
        let analyzed = crate::analyzer::analyze_document_native(&text, Some(&spec)).unwrap();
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

/// The run failed at its marker write, injected or not.
fn assert_marker_write_failed(status: &Status) {
    assert_eq!(status.code(), tonic::Code::Internal, "{status}");
    assert!(
        status.message().contains("write the compaction marker"),
        "{status}"
    );
}

pub(super) fn texts(prefixes: &[(&str, u64)]) -> Vec<String> {
    prefixes
        .iter()
        .flat_map(|&(prefix, rows)| (0..rows).map(move |i| format!("{prefix}{i} common")))
        .collect()
}

/// Reopen the shard and check it serves `expected`, then compact it and
/// check the compacted generation serves the same rows.
pub(super) fn reopen_serves_and_compacts(config: &NodeConfig, expected: Vec<String>) {
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    assert_eq!(served_texts(&node), expected);
    let response = compact(&node, false).unwrap();
    let rows = expected.len() as u64;
    assert_eq!(response.rows_after, rows);
    assert_eq!(response.rows_before, rows + response.tombstones_reclaimed);
    // The compacted generation orders rows by bucket, not by arrival.
    let (mut compacted, mut expected) = (served_texts(&node), expected);
    compacted.sort();
    expected.sort();
    assert_eq!(compacted, expected);
    assert_no_leftovers(config.index_path.as_ref().unwrap());
}

/// Nothing an earlier compaction built is on disk: no work directory, and in
/// the catalog no output that it does not name and none half written.
pub(super) fn assert_no_leftovers(index_path: &Path) {
    assert!(!default_work_dir(index_path).exists());
    assert_eq!(unpublished_outputs(index_path), Vec::<String>::new());
    let segments = crate::node::segments_root(index_path).join("segments");
    for entry in std::fs::read_dir(segments).unwrap() {
        let name = entry.unwrap().file_name();
        assert!(!name.to_string_lossy().starts_with(".tmp-"), "{name:?}");
    }
}

/// The marker's rename landed and its directory sync failed. The run rolls
/// the marker back at once, while the cutover still holds every fence: left
/// on disk, it would make every Flush and seal refuse until the next open
/// rolled it back.
/// The live generation and the published set stay as they were, the staged
/// outputs are removed, and the work directory stays for inspection until the
/// next run clears it. Seals made after the failed run survive a reopen, and
/// the next compaction runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wal_marker_whose_sync_fails_rolls_back_before_later_seals() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("marker-sync-fails");
        append_rows(&node, "row", 6);
        node.flush_index().unwrap();
        let index_path = config.index_path.clone().unwrap();
        let manifest = SegmentCatalog::manifest_path(&crate::node::segments_root(&index_path));
        let before = std::fs::read(&manifest).unwrap();

        let status = compact(&node, true).unwrap_err();
        assert_marker_write_failed(&status);
        assert!(
            status.message().contains("injected directory sync failure"),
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

        append_rows(&node, "later", 3);
        node.flush_index().unwrap();
        let all = texts(&[("row", 6), ("later", 3)]);
        assert_eq!(served_texts(&node), all);
        drop(node);
        reopen_serves_and_compacts(&config, all);
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    })
    .await
    .unwrap();
}

/// The same failure on a shard that has never sealed: the rollback writes
/// back the empty manifest the staging began the catalog with, which the
/// live catalog, having published nothing, flushes past. The tail's rows
/// are flushed after the failed run and survive a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wal_marker_whose_sync_fails_before_any_seal_leaves_nothing_published() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("marker-sync-fails-unsealed");
        append_rows(&node, "row", 4);
        let index_path = config.index_path.clone().unwrap();
        let root = crate::node::segments_root(&index_path);
        assert!(!SegmentCatalog::manifest_path(&root).exists());

        let status = compact(&node, true).unwrap_err();
        assert_marker_write_failed(&status);
        assert!(!marker_path(&index_path).exists());
        let manifest = SegmentCatalog::read_manifest(&root).unwrap().unwrap();
        assert_eq!(manifest, crate::segments::SegmentSetManifest::default());
        assert!(!manifest_backup_path(&root).exists());
        assert!(default_work_dir(&index_path).exists());

        node.flush_index().unwrap();
        assert_eq!(unpublished_outputs(&index_path), Vec::<String>::new());
        let rows = texts(&[("row", 4)]);
        assert_eq!(served_texts(&node), rows);
        drop(node);
        reopen_serves_and_compacts(&config, rows);
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    })
    .await
    .unwrap();
}

/// A marker that cannot be read back after a failed write may be this run's,
/// so nothing is rolled back and it stays for the open. The run with a WAL
/// still removes its staged outputs, as after any of its failures, and the
/// published manifest is untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unreadable_wal_marker_after_a_failed_write_is_left_for_the_open() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("unreadable-marker");
        append_rows(&node, "row", 6);
        node.flush_index().unwrap();
        let index_path = config.index_path.clone().unwrap();
        let manifest = SegmentCatalog::manifest_path(&crate::node::segments_root(&index_path));
        let before = std::fs::read(&manifest).unwrap();
        let PreflightKind::Wal(pre) = node
            .preflight_at_row_boundary(&CompactShardRequest::default())
            .unwrap()
        else {
            panic!("a shard with a WAL preflights to the log path")
        };
        std::fs::create_dir_all(&pre.work_dir).unwrap();
        // Planted after the preflight, so only the marker write meets it: a
        // directory at the marker's path, which the rename onto it and the
        // read back both fail on.
        std::fs::create_dir(marker_path(&index_path)).unwrap();

        let handle = tokio::runtime::Handle::current();
        let status = node
            .build_and_cut_over(&pre, 256, &mut node.analyzer(&handle), &mut false)
            .unwrap_err();
        assert_marker_write_failed(&status);
        assert!(marker_path(&index_path).is_dir());
        assert_eq!(std::fs::read(&manifest).unwrap(), before);
        assert_eq!(unpublished_outputs(&index_path), Vec::<String>::new());
        assert_eq!(served_texts(&node), texts(&[("row", 6)]));
        drop(node);
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    })
    .await
    .unwrap();
}
