//! Opening a WAL shard whose catalog covers fewer rows than its own files
//! say were published: the open refuses before the log opens, so the cut
//! back to the catalog's tip never runs over sealed records.

use super::*;

/// A closed WAL shard with six flushed rows in two sealed segments, and
/// every entry of its directory.
fn flushed_shard(label: &str) -> (NodeConfig, ShardFiles) {
    let (config, node) = wal_shard(label);
    flush_rows(&node, "row", 4);
    flush_rows(&node, "later", 2);
    drop(node);
    let before = shard_files(shard_dir(&config));
    (config, before)
}

fn refusal_of(config: &NodeConfig) -> String {
    let config = config.clone();
    match std::panic::catch_unwind(move || NodeServiceImpl::open(config, None)) {
        Ok(Err(refusal)) => refusal,
        Ok(Ok(node)) => panic!("the open went on and serves {:?}", served_texts(&node)),
        Err(_) => panic!("the open panicked instead of refusing"),
    }
}

/// Reopen the restored shard: it serves its six rows and a compaction from
/// its log keeps them all.
fn serves_and_compacts_every_row(config: &NodeConfig) {
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    assert_eq!(served_texts(&node).len(), 6);
    let compacted = node
        .compact_shard(&crate::pb::CompactShardRequest::default())
        .unwrap();
    assert_eq!((compacted.rows_before, compacted.rows_after), (6, 6));
    assert_eq!(served_texts(&node).len(), 6);
    drop(node);
    remove_shard(config);
}

fn manifest_of(config: &NodeConfig) -> PathBuf {
    let root = segments_root(config.index_path.as_ref().unwrap());
    crate::segments::SegmentCatalog::manifest_path(&root)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_manifest_under_an_overlay_refuses_before_the_log() {
    tokio::task::spawn_blocking(|| {
        let (config, before) = flushed_shard("missing-manifest");
        let manifest = manifest_of(&config);
        std::fs::rename(&manifest, set_aside(&manifest)).unwrap();
        let refusal = refusal_of(&config);
        assert!(refusal.contains("covers 6 sealed rows"), "{refusal}");
        assert!(
            refusal.contains(&manifest.display().to_string()),
            "{refusal}"
        );
        std::fs::rename(set_aside(&manifest), &manifest).unwrap();
        assert_eq!(shard_files(shard_dir(&config)), before, "the log is uncut");
        serves_and_compacts_every_row(&config);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_catalog_under_an_overlay_refuses_before_the_log() {
    tokio::task::spawn_blocking(|| {
        let (config, before) = flushed_shard("missing-catalog");
        let root = segments_root(config.index_path.as_ref().unwrap());
        std::fs::rename(&root, set_aside(&root)).unwrap();
        let refusal = refusal_of(&config);
        assert!(refusal.contains("covers 6 sealed rows"), "{refusal}");
        std::fs::rename(set_aside(&root), &root).unwrap();
        assert_eq!(shard_files(shard_dir(&config)), before, "the log is uncut");
        serves_and_compacts_every_row(&config);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_built_over_a_missing_manifest_stops_before_the_log() {
    tokio::task::spawn_blocking(|| {
        let (config, before) = flushed_shard("missing-manifest-built");
        let manifest = manifest_of(&config);
        std::fs::rename(&manifest, set_aside(&manifest)).unwrap();
        let built = config.clone();
        let stopped = std::panic::catch_unwind(move || {
            NodeServiceImpl::new(Some(fresh_index()), built);
        })
        .unwrap_err();
        let message = stopped.downcast_ref::<String>().unwrap();
        assert!(message.contains("is missing but"), "{message}");
        std::fs::rename(set_aside(&manifest), &manifest).unwrap();
        assert_eq!(shard_files(shard_dir(&config)), before, "the log is uncut");
        remove_shard(&config);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_overlay_past_an_older_manifest_refuses_before_the_log() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("older-manifest");
        flush_rows(&node, "row", 4);
        let manifest = manifest_of(&config);
        let older = std::fs::read(&manifest).unwrap();
        flush_rows(&node, "later", 2);
        drop(node);
        let newer = std::fs::read(&manifest).unwrap();
        std::fs::write(&manifest, &older).unwrap();
        let before = shard_files(shard_dir(&config));
        let refusal = refusal_of(&config);
        assert!(
            refusal.contains("live-doc overlay describes 6 rows but the shard has only 4"),
            "{refusal}"
        );
        assert_eq!(shard_files(shard_dir(&config)), before, "the log is uncut");
        std::fs::write(&manifest, &newer).unwrap();
        serves_and_compacts_every_row(&config);
    })
    .await
    .unwrap();
}

fn log_files(config: &NodeConfig) -> Vec<PathBuf> {
    let wal_dir = crate::wal::wal_dir(config.index_path.as_ref().unwrap());
    let (_, gen_dir) = crate::wal::latest_gen(&wal_dir).unwrap().unwrap();
    let mut files: Vec<PathBuf> = std::fs::read_dir(&gen_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "wal"))
        .collect();
    files.sort();
    assert!(files.len() > 1, "the shard logged rows and markers");
    files
}

fn empty(file: &Path) {
    std::fs::File::options()
        .write(true)
        .open(file)
        .unwrap()
        .set_len(0)
        .unwrap();
}

/// A log emptied under a node that serves six rows: a compaction from it
/// would publish its image as the whole shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compaction_from_a_log_short_of_the_shard_publishes_none() {
    tokio::task::spawn_blocking(|| {
        let (config, _) = flushed_shard("short-log");
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        log_files(&config).iter().for_each(|file| empty(file));
        let refusal = node
            .compact_shard(&crate::pb::CompactShardRequest::default())
            .unwrap_err();
        assert_eq!(refusal.code(), tonic::Code::FailedPrecondition);
        assert!(
            refusal
                .message()
                .contains("covers 0 rows but the shard serves 6"),
            "{refusal}"
        );
        assert_eq!(served_texts(&node).len(), 6);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

/// A log whose flush markers are gone has no durable point for the rows
/// the catalog seals, so it is not known to be that catalog's log: the
/// open refuses it and cuts no row record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_log_with_no_marker_for_the_shard_refuses_the_open_uncut() {
    tokio::task::spawn_blocking(|| {
        let (config, _) = flushed_shard("markerless-log");
        let markers = log_files(&config)
            .into_iter()
            .find(|file| file.ends_with("markers.wal"))
            .expect("a marker file");
        empty(&markers);
        let before = shard_files(shard_dir(&config));
        let refusal = refusal_of(&config);
        assert!(
            refusal.contains("the catalog seals 6 rows but the log at")
                && refusal.contains("holds no durable point for them"),
            "{refusal}"
        );
        assert_eq!(shard_files(shard_dir(&config)), before, "nothing is cut");
        remove_shard(&config);
    })
    .await
    .unwrap();
}

/// A shard that never flushed, with bare segment directories placed where
/// a seal would have renamed them.
fn unflushed_shard_with_segments(label: &str, segments: &[&str]) -> NodeConfig {
    let (config, node) = wal_shard(label);
    drop(node);
    let root = segments_root(config.index_path.as_ref().unwrap());
    for segment in segments {
        std::fs::create_dir_all(root.join("segments").join(segment)).unwrap();
    }
    config
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn segments_renamed_before_a_first_publication_still_open() {
    tokio::task::spawn_blocking(|| {
        for segments in [
            &["seg-00000001"][..],
            &["source-0a1b-1-0", "source-0a1b-1-1"],
        ] {
            let config = unflushed_shard_with_segments("unpublished-segments", segments);
            let root = segments_root(config.index_path.as_ref().unwrap());
            let node = NodeServiceImpl::open(config.clone(), None).unwrap();
            assert!(served_texts(&node).is_empty());
            drop(node);
            for segment in segments {
                let kept = root.join("segments").join(segment);
                assert_eq!(
                    entry_at(&kept),
                    Entry::Directory,
                    "the open removes no segment"
                );
            }
            remove_shard(&config);
        }
    })
    .await
    .unwrap();
}
