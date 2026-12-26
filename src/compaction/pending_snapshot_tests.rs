//! A failed closing Flush keeps snapshot installation behind compaction recovery.

use super::failed_commit::compact_failing_the_removal;
use super::*;
use crate::compaction::recovery::{CommitFault, FAIL_COMMIT};
use crate::compaction::segment_staging_hook::{install_at, Point};
use crate::pb::node_service_server::NodeService;
use crate::pb::{install_snapshot_from_request::Source, InstallSnapshotFromRequest};
use std::path::{Path, PathBuf};

/// A cutover left pending by a closing flush that cannot remove its marker.
pub(super) fn pending_cutover(fixture: &Fixture) {
    fixture.append(0);
    fixture.append(1);
    fixture.node.flush_index().unwrap();
    compact_failing_the_removal(fixture);
    let guard = fixture.node.state.read().unwrap();
    assert!(
        guard.pending_compaction.is_some(),
        "the cutover reached serving state"
    );
    assert_eq!(guard.wal.as_ref().unwrap().generation(), 1);
}

fn recovery_files(index_path: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let root = crate::node::segments_root(index_path);
    [
        SegmentCatalog::manifest_path(&root),
        manifest_backup_path(&root),
        marker_path(index_path),
    ]
    .into_iter()
    .map(|path| {
        let bytes = std::fs::read(&path).unwrap();
        (path, bytes)
    })
    .collect()
}

fn serving_identity(node: &NodeServiceImpl) -> (u64, u64, u64, Vec<u8>) {
    let guard = node.state.read().unwrap();
    assert!(guard.pending_compaction.is_some());
    let Some(Bm25Shard::Segmented(shard)) = guard.bm25.as_ref() else {
        panic!("segments")
    };
    (
        guard.stats_epoch,
        guard.wal.as_ref().unwrap().generation(),
        guard.index.as_ref().unwrap().len() as u64,
        serde_json::to_vec(shard.snapshot().manifest()).unwrap(),
    )
}

/// A donor's exported snapshot: the donor (which owns the directory) and
/// the repository path.
fn exported_snapshot() -> (Fixture, PathBuf) {
    let donor = Fixture::new();
    donor.append(0);
    donor.append(1);
    donor.node.flush_index().unwrap();
    let repository = donor.directory.join("repository");
    donor.node.export_snapshot_blocking(&repository).unwrap();
    (donor, repository)
}

fn install_from(node: &NodeServiceImpl, repository: &Path) -> Result<(), Status> {
    tokio::runtime::Handle::current()
        .block_on(
            node.install_snapshot_from(tonic::Request::new(InstallSnapshotFromRequest {
                source: Some(Source::Directory(repository.display().to_string())),
                ..Default::default()
            })),
        )
        .map(drop)
}

fn run_pending_snapshot() {
    let (_donor, repository) = exported_snapshot();
    let recipient = Fixture::new();
    pending_cutover(&recipient);
    let index_path = recipient.config.index_path.as_ref().unwrap();
    let files = recovery_files(index_path);
    let serving = serving_identity(&recipient.node);
    let texts = Fixture::texts(&recipient.node);
    let error = install_from(&recipient.node, &repository).unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("compaction cutover is pending"));
    assert_eq!(recovery_files(index_path), files);
    assert_eq!(serving_identity(&recipient.node), serving);
    assert_eq!(Fixture::texts(&recipient.node), texts);
    recipient.node.flush_index().unwrap();
    assert!(recipient
        .node
        .state
        .read()
        .unwrap()
        .pending_compaction
        .is_none());
    assert!(!marker_path(index_path).exists());
    assert!(!manifest_backup_path(&crate::node::segments_root(index_path)).exists());
    let reopened = NodeServiceImpl::open(recipient.config.clone(), None).unwrap();
    assert_eq!(Fixture::texts(&reopened), texts);
    assert_eq!(
        reopened
            .state
            .read()
            .unwrap()
            .wal
            .as_ref()
            .unwrap()
            .generation(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_compaction_refuses_segment_snapshot_until_closing_flush() {
    tokio::task::spawn_blocking(run_pending_snapshot)
        .await
        .unwrap();
}

/// A marker on disk with no cutover pending refuses a snapshot install, a
/// Flush and a WAL read, the one after a refused Flush synced the log
/// included: the next open rolls back to the manifest the marker names.
fn run_stranded_marker_snapshot() {
    use super::failed_commit::read_wal_from;
    let (_donor, repository) = exported_snapshot();
    let recipient = Fixture::new();
    recipient.append(0);
    recipient.node.flush_index().unwrap();
    let index_path = recipient.config.index_path.as_ref().unwrap();
    std::fs::write(marker_path(index_path), b"left by a failed install").unwrap();
    recipient.append(1);
    for status in [
        install_from(&recipient.node, &repository),
        recipient.node.flush_index().map(drop),
        read_wal_from(&recipient.node, 0),
        read_wal_from(&recipient.node, 0),
    ] {
        let status = status.expect_err("a stranded marker refuses");
        assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
        assert!(status.message().contains("no cutover pending"), "{status}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stranded_marker_refuses_a_snapshot_install_a_flush_and_wal_reads() {
    tokio::task::spawn_blocking(run_stranded_marker_snapshot)
        .await
        .unwrap();
}

/// The next open takes the generation that the compaction read, or the one
/// that a marker names. It would not look at what this log keeps.
fn run_unfinished_swaps_at_a_stop() {
    let stop = |fixture: &Fixture| {
        let last = tokio::runtime::Handle::current().block_on(fixture.node.flush_before_exit());
        last.flushed.map(drop).map_err(|status| (status, last.kept))
    };
    let index_path = |fixture: &Fixture| fixture.config.index_path.clone().unwrap();
    let pending = Fixture::new();
    pending_cutover(&pending);
    pending.append(0);
    install_at(Point::FlushSynced, index_path(&pending), |_| {
        FAIL_COMMIT.with(|fail| fail.set(Some(CommitFault::Removal)));
        Ok(())
    });
    let stranded = Fixture::new();
    stranded.append(0);
    std::fs::write(marker_path(&index_path(&stranded)), b"a failed install").unwrap();

    for (fixture, reason) in [(&pending, "a compaction"), (&stranded, "no cutover")] {
        let (_, kept) = stop(fixture).unwrap_err();
        let why = kept.unwrap_err();
        assert!(why.contains(reason), "{why}");
        let guard = fixture.node.state.read().unwrap();
        let log = guard.wal.as_ref().unwrap().dir();
        assert!(!crate::wal::note_path(log).exists());
    }
    stop(&pending).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_with_an_unfinished_swap_keeps_no_rows_and_says_so() {
    tokio::task::spawn_blocking(run_unfinished_swaps_at_a_stop)
        .await
        .unwrap();
}
