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

/// A log cut back below the rows the shard serves, as an open that took a
/// missing manifest for an empty catalog left it: a compaction from it
/// would publish its image as the whole shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compaction_from_a_log_short_of_the_shard_publishes_none() {
    tokio::task::spawn_blocking(|| {
        let (config, _) = flushed_shard("short-log");
        let wal_dir = crate::wal::wal_dir(config.index_path.as_ref().unwrap());
        let (_, gen_dir) = crate::wal::latest_gen(&wal_dir).unwrap().unwrap();
        assert!(crate::wal::truncate_records_at_or_above(&gen_dir, 0).unwrap() > 0);
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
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
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node).len(), 6);
        drop(node);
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
async fn sealed_segments_past_a_first_seal_refuse_without_a_manifest() {
    tokio::task::spawn_blocking(|| {
        for segments in [&["seg-00000001", "seg-00000002"][..], &["seg-00000007"]] {
            let config = unflushed_shard_with_segments("orphan-segments", segments);
            let refusal = refusal_of(&config);
            assert!(
                refusal.contains("is missing but sealed segments"),
                "{refusal}"
            );
            assert!(refusal.contains(segments[segments.len() - 1]), "{refusal}");
            remove_shard(&config);
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_seal_cut_before_its_publication_still_opens() {
    tokio::task::spawn_blocking(|| {
        let config = unflushed_shard_with_segments("first-seal-crash", &["seg-00000001"]);
        let root = segments_root(config.index_path.as_ref().unwrap());
        std::fs::write(root.join("segments").join("stray-file"), b"not a segment").unwrap();
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert!(served_texts(&node).is_empty());
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}
