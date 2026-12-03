//! A failed closing Flush keeps snapshot installation behind compaction recovery.

use super::failed_commit::compact_failing_the_removal;
use super::*;
use crate::pb::node_service_server::NodeService;
use crate::pb::{install_snapshot_from_request::Source, InstallSnapshotFromRequest};
use std::path::{Path, PathBuf};

/// A cutover left pending by a closing flush that cannot remove its marker.
fn pending_cutover(fixture: &Fixture) {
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
        super::super::manifest_backup_path(&root),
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

fn run_pending_snapshot() {
    let donor = Fixture::new();
    donor.append(0);
    donor.append(1);
    donor.node.flush_index().unwrap();
    let repository = donor.directory.join("repository");
    donor.node.export_snapshot_blocking(&repository).unwrap();
    let recipient = Fixture::new();
    pending_cutover(&recipient);
    let index_path = recipient.config.index_path.as_ref().unwrap();
    let files = recovery_files(index_path);
    let serving = serving_identity(&recipient.node);
    let texts = Fixture::texts(&recipient.node);
    let error = tokio::runtime::Handle::current()
        .block_on(recipient.node.install_snapshot_from(tonic::Request::new(
            InstallSnapshotFromRequest {
                source: Some(Source::Directory(repository.display().to_string())),
                ..Default::default()
            },
        )))
        .unwrap_err();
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
    assert!(!super::super::manifest_backup_path(&crate::node::segments_root(index_path)).exists());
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
