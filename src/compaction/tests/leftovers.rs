//! What a compaction that ended early left on disk, and who may clear it.

use super::cutover_lock::compact;
use super::wal_install::{append_rows, assert_no_leftovers, texts, wal_shard};
use super::walless_fixture::served_texts;
use super::*;
use crate::compaction::work_dir::WorkDir;
use crate::segments::clear_compaction_leftovers;
use segment_staging_hook::{install_at, Point};

fn compact_in(node: &NodeServiceImpl, work_dir: &Path) -> Result<CompactShardResponse, Status> {
    node.compact_shard(&CompactShardRequest {
        work_dir: work_dir.display().to_string(),
        ..Default::default()
    })
}

fn refused(answer: Result<CompactShardResponse, Status>, why: &str) {
    let status = answer.unwrap_err();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
    assert!(status.message().contains(why), "{status}");
}

fn sorted(mut texts: Vec<String>) -> Vec<String> {
    texts.sort();
    texts
}

/// A run that gives up before its cutover has published nothing. It takes
/// its copy of the shard off the disk, and the next run goes through.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_that_gives_up_leaves_nothing() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("leftovers-gives-up");
        append_rows(&node, "row", 6);
        node.flush_index().unwrap();
        let index_path = config.index_path.clone().unwrap();
        let named = index_path.with_file_name("elsewhere");
        for work_dir in [default_work_dir(&index_path), named] {
            let built = work_dir.join("build");
            install_at(Point::CaughtUp, index_path.clone(), move |_| {
                assert!(built.exists());
                Err("writes outpace compaction".into())
            });
            compact_in(&node, &work_dir).unwrap_err();
            assert!(!work_dir.exists());
            assert_no_leftovers(&index_path);
            assert_eq!(compact_in(&node, &work_dir).unwrap().rows_after, 6);
            assert!(!work_dir.exists());
        }
        drop(node);
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    })
    .await
    .unwrap();
}

/// A run clears a work directory only when it is this shard's and no run is
/// at work in it. Any other stays as it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_this_shards_own_work_directory_is_cleared() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("leftovers-work-dir");
        append_rows(&node, "row", 6);
        node.flush_index().unwrap();
        let index_path = config.index_path.clone().unwrap();
        let work_dir = index_path.with_file_name("elsewhere");
        let kept = work_dir.join("notes");
        let fill = || std::fs::write(&kept, b"kept").unwrap();

        // Someone's files, with nothing that says a compaction left them.
        std::fs::create_dir(&work_dir).unwrap();
        fill();
        refused(compact_in(&node, &work_dir), "is not empty");
        assert_eq!(std::fs::read(&kept).unwrap(), b"kept");
        std::fs::remove_dir_all(&work_dir).unwrap();

        // What a dead run of another shard left.
        let other = index_path.with_file_name("other.vector");
        drop(WorkDir::claim(&other, &work_dir).unwrap());
        fill();
        refused(compact_in(&node, &work_dir), "is not empty");
        assert_eq!(std::fs::read(&kept).unwrap(), b"kept");
        std::fs::remove_dir_all(&work_dir).unwrap();

        // A run that is at work, as in another process: the claim counts.
        for work_dir in [work_dir.clone(), default_work_dir(&index_path)] {
            let running = WorkDir::claim(&index_path, &work_dir).unwrap();
            let file = work_dir.join("notes");
            std::fs::write(&file, b"kept").unwrap();
            refused(
                compact_in(&node, &work_dir),
                "another compaction is at work",
            );
            assert_eq!(std::fs::read(&file).unwrap(), b"kept");
            // It dies. A dry run leaves the directory alone, a run clears it.
            drop(running);
            node.compact_shard(&CompactShardRequest {
                work_dir: work_dir.display().to_string(),
                dry_run: true,
                ..Default::default()
            })
            .unwrap();
            assert!(file.exists());
            assert_eq!(compact_in(&node, &work_dir).unwrap().rows_after, 6);
            assert!(!work_dir.exists());
        }
        assert_eq!(sorted(served_texts(&node)), texts(&[("row", 6)]));
        drop(node);
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    })
    .await
    .unwrap();
}

/// In the catalog, a compaction's outputs go when no manifest names them:
/// neither the live one nor the copy a rollback restores. Other segments
/// are not a compaction's to clear.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outputs_that_a_manifest_names_stay() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("leftovers-outputs");
        append_rows(&node, "row", 6);
        node.flush_index().unwrap();
        compact(&node).unwrap();
        let index_path = config.index_path.clone().unwrap();
        let root = crate::node::segments_root(&index_path);
        let live = SegmentCatalog::read_manifest(&root).unwrap().unwrap();
        assert!(live.segments[0].segment_id.starts_with("cmp-000001-"));
        let mut copied = live.clone();
        copied.segments[0].segment_id = "cmp-000007-0000".into();
        let copy = manifest_backup_path(&root);
        crate::segments::write_manifest_file(&copy, &copied).unwrap();

        let segments = root.join("segments");
        let plant = |name: &str| {
            std::fs::create_dir(segments.join(name)).unwrap();
            std::fs::write(segments.join(name).join("documents.bm25"), b"x").unwrap();
        };
        let stay = ["cmp-000007-0000", "seg-00000099", ".tmp-seg-00000099-1-1"];
        let go = [
            "cmp-000002-0000",
            "cmp-000009-0003",
            ".tmp-cmp-000002-0001-1-2",
        ];
        stay.into_iter().chain(go).for_each(plant);
        clear_compaction_leftovers(&root).unwrap();
        for name in stay {
            assert!(segments.join(name).exists(), "{name}");
        }
        for name in go {
            assert!(!segments.join(name).exists(), "{name}");
        }

        // Manifests that cannot be read name anything: nothing goes.
        plant(go[0]);
        std::fs::write(&copy, b"{").unwrap();
        clear_compaction_leftovers(&root).unwrap_err();
        assert!(segments.join(go[0]).exists());

        drop(node);
        let node = NodeServiceImpl::open(config, None).unwrap();
        assert_eq!(sorted(served_texts(&node)), texts(&[("row", 6)]));
        drop(node);
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    })
    .await
    .unwrap();
}
