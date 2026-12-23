//! On the WAL path, a rollback step that cannot tell whether the file or
//! directory it settles is there stops the open with the marker still on
//! disk, and the first open that can tell rolls the shard back.

use super::failed_commit::{
    assert_rolled_back, compact_failing_the_removal, pending_after_more_seals, stop,
};
use super::*;
use crate::compaction::live_docs_backup_path;
use crate::compaction::tests::failed_commit::sorted_texts;

/// The entry a rollback step cannot look at.
#[derive(Clone, Copy, Debug)]
enum Unreadable {
    /// The sidecar copy the cutover kept.
    KeptSidecar,
    /// The sidecar the new generation wrote where the cutover found none.
    NewSidecar,
    RewrittenGeneration,
    /// The log's directory, a link to a disk that is not mounted: nothing
    /// under it is there, and it cannot be synced.
    LogDirectory,
}

impl Unreadable {
    fn entry(self, index_path: &std::path::Path) -> std::path::PathBuf {
        let log = wal::wal_dir(index_path);
        match self {
            Self::KeptSidecar => live_docs_backup_path(index_path),
            Self::NewSidecar => crate::node::live_docs_sidecar_path(index_path),
            Self::RewrittenGeneration => wal::gen_dir(&log, 1),
            Self::LogDirectory => log,
        }
    }

    /// Where the link put in the entry's place leads. A link to itself
    /// fails every read through it, and not with "not found".
    fn link_target(self, index_path: &std::path::Path) -> std::path::PathBuf {
        match self {
            Self::LogDirectory => index_path.with_extension("unmounted"),
            looped => looped.entry(index_path),
        }
    }

    /// What the step that meets the entry says it was doing.
    fn step(self) -> &'static str {
        match self {
            Self::KeptSidecar => "find the kept live-docs sidecar",
            Self::NewSidecar => "find the live-docs sidecar",
            Self::RewrittenGeneration => "find the rewritten WAL generation",
            Self::LogDirectory => "find the directory to sync",
        }
    }
}

/// A cutover left pending on a shard that had no live-docs sidecar when it
/// began; returns the texts flushed before the run.
fn pending_without_a_kept_sidecar(fixture: &Fixture) -> Vec<String> {
    fixture.append(0);
    fixture.append(1);
    fixture.node.flush_index().unwrap();
    let index_path = fixture.config.index_path.as_ref().unwrap();
    let sidecar = crate::node::live_docs_sidecar_path(index_path);
    std::fs::remove_file(&sidecar).unwrap();
    let flushed = sorted_texts(&fixture.node);
    compact_failing_the_removal(fixture);
    assert!(sidecar.is_file(), "the closing flush wrote one");
    assert!(!live_docs_backup_path(index_path).exists());
    flushed
}

fn run_unreadable_entry(unreadable: Unreadable) {
    let mut fixture = Fixture::new();
    let flushed = match unreadable {
        Unreadable::NewSidecar => pending_without_a_kept_sidecar(&fixture),
        _ => pending_after_more_seals(&fixture),
    };
    let config = stop(&mut fixture);
    let index_path = config.index_path.clone().unwrap();
    let entry = unreadable.entry(&index_path);
    let aside = fixture.directory.join("aside");
    std::fs::rename(&entry, &aside).unwrap();
    std::os::unix::fs::symlink(unreadable.link_target(&index_path), &entry).unwrap();

    let stopped_config = config.clone();
    let stopped = std::panic::catch_unwind(|| NodeServiceImpl::open(stopped_config, None).err())
        .expect_err("the open stops at the step it cannot settle");
    let message = stopped.downcast_ref::<String>().unwrap();
    let named = format!("{}: {}", unreadable.step(), entry.display());
    assert!(message.contains(&named), "{unreadable:?}: {message}");
    assert!(marker_path(&index_path).is_file(), "{unreadable:?}");

    std::fs::remove_file(&entry).unwrap();
    std::fs::rename(&aside, &entry).unwrap();
    assert_rolled_back(&mut fixture, config, &flushed);
}

async fn stops_then_rolls_back(unreadable: Unreadable) {
    tokio::task::spawn_blocking(move || run_unreadable_entry(unreadable))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kept_sidecar_the_rollback_cannot_look_at_leaves_it_to_a_later_open() {
    stops_then_rolls_back(Unreadable::KeptSidecar).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_sidecar_the_rollback_cannot_look_at_leaves_it_to_a_later_open() {
    stops_then_rolls_back(Unreadable::NewSidecar).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rewritten_generation_the_rollback_cannot_look_at_leaves_it_to_a_later_open() {
    stops_then_rolls_back(Unreadable::RewrittenGeneration).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_log_directory_the_rollback_cannot_sync_leaves_it_to_a_later_open() {
    stops_then_rolls_back(Unreadable::LogDirectory).await;
}
