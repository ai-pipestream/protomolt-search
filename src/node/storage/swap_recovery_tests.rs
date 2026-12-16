//! Recovery of an interrupted catalog swap decides by whether the live
//! manifest reads, not by whether a file stands at its path.

use super::*;

/// A closed WAL shard with four flushed rows.
fn flushed_shard(label: &str) -> NodeConfig {
    let (config, node) = wal_shard(label);
    flush_rows(&node, "row", 4);
    drop(node);
    config
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn catalog_paths(config: &NodeConfig) -> (PathBuf, PathBuf) {
    let index_path = config.index_path.as_ref().unwrap();
    (segments_root(index_path), segments_old_dir(index_path))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_manifest_that_does_not_parse_keeps_the_old_catalog() {
    tokio::task::spawn_blocking(|| {
        let config = flushed_shard("swap-torn");
        let (root, old) = catalog_paths(&config);
        copy_tree(&root, &old);
        let kept = shard_files(&old);
        let manifest = crate::segments::SegmentCatalog::manifest_path(&root);
        std::fs::write(&manifest, b"{\"torn").unwrap();
        let refusal = NodeServiceImpl::open(config.clone(), None)
            .err()
            .expect("a manifest that does not parse refuses the open");
        assert!(refusal.contains("is kept"), "{refusal}");
        assert!(refusal.contains(&old.display().to_string()), "{refusal}");
        assert_eq!(shard_files(&old), kept, "the old catalog is whole");
        assert_eq!(std::fs::read(&manifest).unwrap(), b"{\"torn");
        remove_shard(&config);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_manifest_that_reads_retires_the_old_catalog() {
    tokio::task::spawn_blocking(|| {
        let config = flushed_shard("swap-live");
        let (root, old) = catalog_paths(&config);
        copy_tree(&root, &old);
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node).len(), 4);
        assert_eq!(entry_at(&old), Entry::Missing);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_live_manifest_restores_the_old_catalog() {
    tokio::task::spawn_blocking(|| {
        let config = flushed_shard("swap-between");
        let (root, old) = catalog_paths(&config);
        std::fs::rename(&root, &old).unwrap();
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("half-installed"), b"staged").unwrap();
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node).len(), 4);
        assert_eq!(entry_at(&old), Entry::Missing);
        assert_eq!(entry_at(&root.join("half-installed")), Entry::Missing);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_root_with_sealed_segments_and_no_manifest_keeps_both_catalogs() {
    tokio::task::spawn_blocking(|| {
        let config = flushed_shard("swap-lost-manifest");
        let (root, old) = catalog_paths(&config);
        copy_tree(&root, &old);
        let manifest = crate::segments::SegmentCatalog::manifest_path(&root);
        std::fs::remove_file(&manifest).unwrap();
        let (live, kept) = (shard_files(&root), shard_files(&old));
        let refusal = NodeServiceImpl::open(config.clone(), None)
            .err()
            .expect("sealed segments without a manifest refuse the recovery");
        assert!(refusal.contains("is kept"), "{refusal}");
        assert!(refusal.contains("holds sealed segments"), "{refusal}");
        assert_eq!(shard_files(&root), live, "the live sealed segments stay");
        assert_eq!(shard_files(&old), kept, "the old catalog is whole");
        remove_shard(&config);
    })
    .await
    .unwrap();
}
