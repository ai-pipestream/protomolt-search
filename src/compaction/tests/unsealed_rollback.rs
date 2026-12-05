//! What a failed cutover leaves on a shard with a WAL that has never sealed:
//! its catalog has no manifest, so the rollback has none to return to.

use super::wal_install::{append_rows, reopen_serves_and_compacts, texts, wal_shard};
use super::walless_fixture::served_texts;
use super::*;

/// Every entry under the catalog's `segments` directory.
fn segment_dirs(index_path: &Path) -> Vec<String> {
    let segments = crate::node::segments_root(index_path).join("segments");
    let mut names: Vec<String> = std::fs::read_dir(segments)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// The shard is where it was before the run: no marker, no manifest and no
/// copy of one, no segment, and the log's first generation alone.
fn assert_back_to_no_manifest(node: &NodeServiceImpl, index_path: &Path) {
    let root = crate::node::segments_root(index_path);
    assert!(!marker_path(index_path).exists());
    assert_eq!(SegmentCatalog::read_manifest(&root).unwrap(), None);
    assert!(!manifest_backup_path(&root).exists());
    assert_eq!(segment_dirs(index_path), Vec::<String>::new());
    assert!(!wal::gen_dir(&wal::wal_dir(index_path), 1).exists());
    let generation = crate::node::read_shard(&node.state)
        .wal
        .as_ref()
        .map(WalWriter::generation);
    assert_eq!(generation, Some(0));
}

/// The cutover's publication lands, the rename before a directory sync
/// that fails, and the run rolls back while it still holds its fences. The
/// catalog had no manifest and the live catalog still expects none, so the
/// rollback leaves none: with one in place every later Flush would refuse
/// until a reopen, which drops the rows no Flush could ack. The rows the
/// tail held and the rows written after the failed run flush and survive a
/// reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_landed_before_a_failure_on_an_unsealed_shard_leaves_no_manifest() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("unsealed-publication-sync");
        append_rows(&node, "row", 4);
        let index_path = config.index_path.clone().unwrap();
        let root = crate::node::segments_root(&index_path);
        assert_eq!(SegmentCatalog::read_manifest(&root).unwrap(), None);

        // The next manifest this thread writes is the cutover's publication:
        // nothing has sealed, and the marker is another file.
        crate::segments::FAIL_SET_SYNC.with(|fail| fail.set(true));
        let status = node
            .compact_shard(&CompactShardRequest::default())
            .unwrap_err();
        assert!(
            !crate::segments::FAIL_SET_SYNC.with(std::cell::Cell::take),
            "the publication took the injected fault"
        );
        assert_eq!(status.code(), tonic::Code::Internal, "{status}");
        assert!(
            status.message().contains("publish the compacted set")
                && status.message().contains("injected directory sync failure"),
            "{status}"
        );
        assert_back_to_no_manifest(&node, &index_path);
        assert_eq!(served_texts(&node), texts(&[("row", 4)]));
        std::fs::remove_dir_all(default_work_dir(&index_path)).unwrap();

        append_rows(&node, "later", 2);
        node.flush_index().unwrap();
        let all = texts(&[("row", 4), ("later", 2)]);
        assert_eq!(served_texts(&node), all);
        drop(node);
        reopen_serves_and_compacts(&config, all);
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    })
    .await
    .unwrap();
}
