//! What a WAL cutover that fails once its manifest is on disk leaves: the
//! catalog it found, with the manifest it kept. On a shard that has never
//! sealed that is the empty one the staging put there, or none when no row
//! was live and nothing was staged.

use super::wal_install::{append_rows, reopen_serves_and_compacts, texts, wal_shard};
use super::walless_fixture::served_texts;
use super::*;
use crate::segments::SegmentSetManifest;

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

/// The shard has published nothing, as before the run: no marker, the
/// manifest is `manifest` with no copy of one, no segment, and the log's
/// first generation alone.
fn assert_nothing_published(
    node: &NodeServiceImpl,
    index_path: &Path,
    manifest: Option<SegmentSetManifest>,
) {
    let root = crate::node::segments_root(index_path);
    assert!(!marker_path(index_path).exists());
    assert_eq!(SegmentCatalog::read_manifest(&root).unwrap(), manifest);
    assert!(!manifest_backup_path(&root).exists());
    assert_eq!(segment_dirs(index_path), Vec::<String>::new());
    assert!(!wal::gen_dir(&wal::wal_dir(index_path), 1).exists());
    let generation = crate::node::read_shard(&node.state)
        .wal
        .as_ref()
        .map(WalWriter::generation);
    assert_eq!(generation, Some(0));
}

/// How the cutover fails once its manifest is on disk.
#[derive(Clone, Copy, Debug)]
enum AfterPublication {
    /// The manifest's rename lands and its directory sync fails.
    ManifestSync,
    /// The publication is durable and adopting the compacted set fails.
    Adoption,
}

/// Compact on this thread with the cutover failing at `fault`. A run with a
/// WAL seals nothing, and the manifest copy and the marker are other files,
/// so the next manifest the thread writes is the cutover's publication.
fn compact_failing(node: &NodeServiceImpl, fault: AfterPublication) {
    use super::super::cutover::FAIL_ADOPTION;
    use crate::segments::FAIL_SET_SYNC;
    let armed = match fault {
        AfterPublication::ManifestSync => &FAIL_SET_SYNC,
        AfterPublication::Adoption => &FAIL_ADOPTION,
    };
    armed.with(|fail| fail.set(true));
    let status = node
        .compact_shard(&CompactShardRequest::default())
        .expect_err("the cutover fails past its publication");
    assert!(
        !armed.with(std::cell::Cell::take),
        "the cutover took the injected fault"
    );
    assert_eq!(status.code(), tonic::Code::Internal, "{status}");
    let expected = match fault {
        AfterPublication::ManifestSync => "publish the compacted set: injected directory sync",
        AfterPublication::Adoption => "injected adoption failure after the publication",
    };
    assert!(status.message().contains(expected), "{status}");
}

/// The cutover's manifest reaches disk and the run then fails and rolls
/// back while it still holds its fences. The serving catalog has published
/// nothing, so the rollback leaves the empty manifest the staging began
/// with: over the cutover's own, every later Flush would refuse until a
/// reopen, which drops the rows no Flush could ack. The rows the tail held
/// and the rows written after the failed run flush and survive a reopen.
fn run_unsealed_failure_after_publication(fault: AfterPublication) {
    let (config, node) = wal_shard(&format!("unsealed-{fault:?}"));
    append_rows(&node, "row", 4);
    let index_path = config.index_path.clone().unwrap();
    let root = crate::node::segments_root(&index_path);
    assert_eq!(SegmentCatalog::read_manifest(&root).unwrap(), None);

    compact_failing(&node, fault);
    assert_nothing_published(&node, &index_path, Some(SegmentSetManifest::default()));
    assert_eq!(served_texts(&node), texts(&[("row", 4)]));
    std::fs::remove_dir_all(default_work_dir(&index_path)).unwrap();

    append_rows(&node, "later", 2);
    node.flush_index().unwrap();
    let all = texts(&[("row", 4), ("later", 2)]);
    assert_eq!(served_texts(&node), all);
    drop(node);
    reopen_serves_and_compacts(&config, all);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_landed_before_a_failure_on_an_unsealed_shard_leaves_nothing_published() {
    tokio::task::spawn_blocking(|| {
        run_unsealed_failure_after_publication(AfterPublication::ManifestSync)
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_publication_before_a_failure_on_an_unsealed_shard_leaves_nothing_published() {
    tokio::task::spawn_blocking(|| {
        run_unsealed_failure_after_publication(AfterPublication::Adoption)
    })
    .await
    .unwrap();
}

/// A shard whose every row was deleted before it ever sealed: the run
/// stages nothing, so the cutover finds no manifest to keep, and the
/// rollback removes the one it published. The shard takes rows from there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_before_a_failure_without_a_live_row_leaves_no_manifest() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("unsealed-without-rows");
        append_rows(&node, "row", 4);
        {
            let mut guard = node.state.write().unwrap();
            node.delete_documents_locked(&mut guard, &[0, 1, 2, 3], None)
                .unwrap();
        }
        let index_path = config.index_path.clone().unwrap();

        compact_failing(&node, AfterPublication::Adoption);
        assert_nothing_published(&node, &index_path, None);
        std::fs::remove_dir_all(default_work_dir(&index_path)).unwrap();

        append_rows(&node, "later", 2);
        node.flush_index().unwrap();
        drop(node);
        let node = NodeServiceImpl::open(config, None).unwrap();
        assert_eq!(served_texts(&node), texts(&[("later", 2)]));
        drop(node);
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    })
    .await
    .unwrap();
}

/// The same failures on a shard that has sealed: the cutover kept its
/// manifest, and the rollback writes it back byte for byte and keeps the
/// sealed segment, so the shard flushes on and a reopen serves every row.
fn run_sealed_failure_after_publication(fault: AfterPublication) {
    let (config, node) = wal_shard(&format!("sealed-{fault:?}"));
    append_rows(&node, "row", 4);
    node.flush_index().unwrap();
    let index_path = config.index_path.clone().unwrap();
    let root = crate::node::segments_root(&index_path);
    let manifest = SegmentCatalog::manifest_path(&root);
    let before = std::fs::read(&manifest).unwrap();
    let sealed = segment_dirs(&index_path);
    assert_eq!(sealed.len(), 1, "{sealed:?}");
    append_rows(&node, "mid", 2);

    compact_failing(&node, fault);
    assert!(!marker_path(&index_path).exists());
    assert!(!manifest_backup_path(&root).exists());
    assert_eq!(std::fs::read(&manifest).unwrap(), before);
    assert_eq!(segment_dirs(&index_path), sealed);
    assert!(!wal::gen_dir(&wal::wal_dir(&index_path), 1).exists());
    std::fs::remove_dir_all(default_work_dir(&index_path)).unwrap();

    append_rows(&node, "later", 2);
    node.flush_index().unwrap();
    let all = texts(&[("row", 4), ("mid", 2), ("later", 2)]);
    assert_eq!(served_texts(&node), all);
    drop(node);
    reopen_serves_and_compacts(&config, all);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_landed_before_a_failure_on_a_sealed_shard_restores_its_manifest() {
    tokio::task::spawn_blocking(|| {
        run_sealed_failure_after_publication(AfterPublication::ManifestSync)
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_publication_before_a_failure_on_a_sealed_shard_restores_its_manifest() {
    tokio::task::spawn_blocking(|| {
        run_sealed_failure_after_publication(AfterPublication::Adoption)
    })
    .await
    .unwrap();
}

/// A restart while the cutover of a shard that never sealed is pending its
/// commit: the open rolls back to a catalog that has published nothing. No Flush
/// acked a row before the run, so the reopened shard serves none, as after
/// any restart without a Flush, and it flushes from there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_while_an_unsealed_shards_commit_is_pending_rolls_back_to_nothing_published() {
    use super::super::recovery::{CommitFault, FAIL_COMMIT};
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("unsealed-pending-restart");
        append_rows(&node, "row", 4);
        let index_path = config.index_path.clone().unwrap();
        let root = crate::node::segments_root(&index_path);
        FAIL_COMMIT.with(|fail| fail.set(Some(CommitFault::Removal)));
        let status = node
            .compact_shard(&CompactShardRequest::default())
            .expect_err("the closing flush fails its commit");
        assert_eq!(FAIL_COMMIT.with(std::cell::Cell::take), None);
        assert!(
            status.message().contains("complete compaction cutover"),
            "{status}"
        );
        assert!(marker_path(&index_path).is_file());
        assert!(manifest_backup_path(&root).is_file());
        let published = SegmentCatalog::read_manifest(&root).unwrap().unwrap();
        assert_eq!(published.segments.len(), segment_dirs(&index_path).len());
        drop(node);

        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_nothing_published(&node, &index_path, Some(SegmentSetManifest::default()));
        assert_eq!(served_texts(&node), Vec::<String>::new());
        std::fs::remove_dir_all(default_work_dir(&index_path)).unwrap();
        append_rows(&node, "later", 3);
        node.flush_index().unwrap();
        drop(node);
        let node = NodeServiceImpl::open(config, None).unwrap();
        assert_eq!(served_texts(&node), texts(&[("later", 3)]));
        drop(node);
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    })
    .await
    .unwrap();
}
