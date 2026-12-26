//! A crash after a cutover staged its marker and before it moved the marker
//! into place. Nothing is published yet, so the next open serves the
//! generation the run would have replaced, and clears what the run staged.

use super::cutover_lock::{compact, staged_markers};
use super::wal_install::{append_rows, wal_shard};
use super::walless_fixture::{open_walless, served_texts, walless_fixture};
use super::*;
use segment_staging_hook::{install_at, Point};

/// Copy the directory `from` to `to`: what the next open finds when the
/// process dies now.
pub(super) fn copy_directory(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::create_dir(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_directory(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

/// The next run refuses the segments and the work directory of one that did
/// not finish, by name, until they are removed by hand.
pub(super) fn remove_what_the_run_built(index_path: &Path) {
    std::fs::remove_dir_all(default_work_dir(index_path)).unwrap();
    let segments = crate::node::segments_root(index_path).join("segments");
    for entry in std::fs::read_dir(segments).unwrap() {
        let entry = entry.unwrap();
        if entry.file_name().to_string_lossy().starts_with("cmp-") {
            std::fs::remove_dir_all(entry.path()).unwrap();
        }
    }
}

fn delete_row(node: &NodeServiceImpl, row: u64) {
    let mut guard = crate::node::write_shard(&node.state);
    let answer = node
        .delete_documents_locked(&mut guard, &[row], None)
        .unwrap();
    assert_eq!(answer.deleted, 1);
}

/// Take the shard's directory as it is between the staged marker and the
/// landed one, open that copy and compare it with the shard before the run,
/// whose rows and deletes a flush had all acknowledged. The copy then runs
/// the compaction to its end.
fn run_crash_before_the_marker_lands(
    index_path: &Path,
    node: &NodeServiceImpl,
    open: impl FnOnce(PathBuf) -> NodeServiceImpl,
) {
    let before = served_texts(node);
    let directory = index_path.parent().unwrap().to_path_buf();
    let crashed = directory.with_extension("crashed");
    let copy = crashed.clone();
    let source = directory.clone();
    install_at(Point::CommitStaged, index_path.to_path_buf(), move |_| {
        copy_directory(&source, &copy).map_err(|error| error.to_string())
    });
    compact(node).unwrap();

    let index_path = crashed.join(index_path.file_name().unwrap());
    assert!(!marker_path(&index_path).exists());
    assert_eq!(staged_markers(&index_path).len(), 1);
    let reopened = open(index_path.clone());
    assert_eq!(served_texts(&reopened), before);
    assert_eq!(staged_markers(&index_path), Vec::<String>::new());
    assert!(!live_docs_backup_path(&index_path).exists());
    assert!(!manifest_backup_path(&crate::node::segments_root(&index_path)).exists());

    remove_what_the_run_built(&index_path);
    compact(&reopened).unwrap();
    let sorted = |mut texts: Vec<String>| {
        texts.sort();
        texts
    };
    assert_eq!(sorted(served_texts(&reopened)), sorted(before));
    drop(reopened);
    std::fs::remove_dir_all(crashed).unwrap();
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_before_the_marker_lands_loses_nothing_with_a_log() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("staged-crash");
        append_rows(&node, "row", 6);
        node.flush_index().unwrap();
        delete_row(&node, 1);
        append_rows(&node, "tail", 2);
        node.flush_index().unwrap();
        let index_path = config.index_path.clone().unwrap();
        run_crash_before_the_marker_lands(&index_path, &node, |index_path| {
            let config = NodeConfig {
                index_path: Some(index_path),
                ..config
            };
            NodeServiceImpl::open(config, None).unwrap()
        });
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_before_the_marker_lands_loses_nothing_without_a_log() {
    let (index_path, node) = walless_fixture("staged-crash", 60);
    tokio::task::spawn_blocking(move || {
        delete_row(&node, 7);
        node.flush_index().unwrap();
        run_crash_before_the_marker_lands(&index_path, &node, |path| open_walless(&path));
    })
    .await
    .unwrap();
}

/// An open clears what crashed runs staged, whatever process id they had,
/// and leaves the file of a run at work.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_staged_markers_are_cleared_and_a_running_one_stays() {
    let (index_path, node) = walless_fixture("stale-staged", 60);
    tokio::task::spawn_blocking(move || {
        let marker = marker_path(&index_path);
        let mut stale = crate::compaction::recovery::staged_prefix(&marker);
        stale.push("1");
        let stale = marker.with_file_name(stale);
        let path = index_path.clone();
        install_at(Point::CommitStaged, index_path.clone(), move |_| {
            let own = staged_markers(&path);
            std::fs::write(&stale, b"{").map_err(|error| error.to_string())?;
            crate::compaction::retire_staged_markers(&path);
            assert!(!stale.exists(), "the stale marker is still there");
            assert_eq!(staged_markers(&path), own);
            Ok(())
        });
        compact(&node).unwrap();
        assert_eq!(staged_markers(&index_path), Vec::<String>::new());
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    })
    .await
    .unwrap();
}
