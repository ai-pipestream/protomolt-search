//! A node of one collection that is started over the files of another
//! one's shard stops, and leaves the shard to its own node.

use super::*;

fn named(config: &NodeConfig, collection: &str) -> NodeConfig {
    NodeConfig {
        collection: collection.to_string(),
        ..config.clone()
    }
}

/// The shard's own node may be running, with rows in the log that no
/// segment holds yet. An open cuts such rows, so it has to stop before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_of_another_collection_leaves_the_log_as_it_is() {
    tokio::task::spawn_blocking(|| {
        let (unnamed, node) = wal_shard("other-collection");
        drop(node);
        let config = named(&unnamed, "first");
        let running = NodeServiceImpl::open(config.clone(), None).unwrap();
        flush_rows(&running, "row", 2);
        append_rows(&running, "late", 2);
        let synced = write_shard(&running.state).wal.as_mut().unwrap().flush();
        synced.unwrap();
        let before = shard_files(shard_dir(&config));

        for collection in ["second", ""] {
            let other = named(&unnamed, collection);
            let stopped = std::panic::catch_unwind(|| NodeServiceImpl::open(other, None));
            let files = shard_files(shard_dir(&config));
            assert_eq!(files, before, "after a node of {collection:?}");
            let stopped = stopped.err().expect("the open stops");
            let message = stopped.downcast_ref::<String>().unwrap();
            assert!(
                message.contains("belongs to collection \"first\""),
                "{message}"
            );
        }
        running.flush_index().unwrap();
        drop(running);
        let reopened = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&reopened).len(), 4);
        drop(reopened);
        remove_shard(&config);
    })
    .await
    .unwrap();
}
