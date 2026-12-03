//! A commit marker that stays on disk with no cutover pending refuses the
//! next run on the WAL path before it writes anything.

use super::pending_snapshot::{pending_cutover, recovery_files};
use super::*;
use crate::compaction::{default_work_dir, marker_path};
use std::path::Path;

fn segment_dirs(index_path: &Path) -> std::collections::BTreeSet<String> {
    std::fs::read_dir(crate::node::segments_root(index_path).join("segments"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect()
}

/// Leave the marker of a cut-over run on disk with no commit pending, as a
/// closing flush whose marker removal fails leaves it: the commit takes the
/// pending cutover before it removes the marker. The next flush then
/// succeeds.
fn strand_the_marker(fixture: &Fixture) {
    let obstruction = pending_cutover(fixture);
    std::fs::remove_dir(&obstruction).unwrap();
    let pending = fixture
        .node
        .state
        .write()
        .unwrap()
        .pending_compaction
        .take();
    assert!(pending.is_some(), "the cutover reached serving state");
    drop(pending);
    fixture.node.flush_index().unwrap();
    let index_path = fixture.config.index_path.as_ref().unwrap();
    assert!(marker_path(index_path).is_file());
    // A run with a WAL leaves its work directory after any failure past
    // the preflight; an operator removes it as its refusal says.
    std::fs::remove_dir_all(default_work_dir(index_path)).unwrap();
}

fn run_stale_marker() {
    let fixture = Fixture::new();
    strand_the_marker(&fixture);
    let index_path = fixture.config.index_path.as_ref().unwrap();
    let files = recovery_files(index_path);
    let segments = segment_dirs(index_path);
    let texts = Fixture::texts(&fixture.node);
    for dry_run in [false, true] {
        let status = fixture
            .node
            .compact_shard(&CompactShardRequest {
                dry_run,
                ..Default::default()
            })
            .expect_err("a marker on disk with no pending cutover refuses the run");
        assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
        let marker = marker_path(index_path).display().to_string();
        assert!(status.message().contains(&marker), "{status}");
    }
    assert_eq!(recovery_files(index_path), files);
    assert_eq!(segment_dirs(index_path), segments);
    assert!(!default_work_dir(index_path).exists());
    assert_eq!(Fixture::texts(&fixture.node), texts);

    // The marker's rollback at the next open still finds the manifest copy
    // it was written with, so the shard opens on every row (under the labels
    // of the generation it returns to).
    let reopened = NodeServiceImpl::open(fixture.config.clone(), None).unwrap();
    assert!(!marker_path(index_path).exists());
    let mut reopened_texts = Fixture::texts(&reopened);
    let mut texts = texts;
    reopened_texts.sort();
    texts.sort();
    assert_eq!(reopened_texts, texts);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_marker_with_no_pending_cutover_refuses_a_wal_run() {
    tokio::task::spawn_blocking(run_stale_marker).await.unwrap();
}
