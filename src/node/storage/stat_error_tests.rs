//! A live-docs overlay that is there but cannot be read is not "no
//! overlay": the reshard source and the reconcile child refuse it instead
//! of bringing every deleted row back.

use super::*;

/// A WAL shard with four flushed rows whose overlay is replaced by a link
/// to itself: every read of it fails, and not with "not found".
fn shard_with_looped_overlay(label: &str) -> (NodeConfig, NodeServiceImpl, PathBuf) {
    let (config, node) = wal_shard(label);
    flush_rows(&node, "row", 4);
    let overlay = live_docs_sidecar_path(config.index_path.as_ref().unwrap());
    std::fs::remove_file(&overlay).unwrap();
    std::os::unix::fs::symlink(&overlay, &overlay).unwrap();
    (config, node, overlay)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reshard_source_refuses_an_overlay_it_cannot_read() {
    tokio::task::spawn_blocking(|| {
        let (config, node, overlay) = shard_with_looped_overlay("reshard-loop");
        drop(node);
        let wal_dir = crate::wal::wal_dir(config.index_path.as_ref().unwrap());
        let (_, gen_dir) = crate::wal::latest_gen(&wal_dir).unwrap().unwrap();
        let refusal = crate::reshard::open_segment_sources(&[gen_dir])
            .err()
            .expect("an overlay that cannot be read refuses the source");
        assert!(
            refusal.contains(&overlay.display().to_string()),
            "{refusal}"
        );
        remove_shard(&config);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reconcile_child_refuses_an_overlay_it_cannot_read() {
    tokio::task::spawn_blocking(|| {
        let (config, node, overlay) = shard_with_looped_overlay("reconcile-loop");
        drop(node);
        let refusal = crate::reconcile::open_child(config.index_path.as_ref().unwrap())
            .err()
            .expect("an overlay that cannot be read refuses the child");
        assert!(
            refusal.contains(&overlay.display().to_string()),
            "{refusal}"
        );
        remove_shard(&config);
    })
    .await
    .unwrap();
}
