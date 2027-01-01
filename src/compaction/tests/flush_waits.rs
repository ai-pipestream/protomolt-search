//! A flush seals the rows and writes the new list of segments. While the disk takes
//! the segment and the list, documents and searches go on.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::channel;
use std::time::Duration;

use super::wal_install::{append_rows, wal_shard};
use super::walless_fixture::served_texts;
use super::*;
use crate::disk_watch::watched;

/// A document arrives at `node` while another thread waits for the disk, and then a
/// search. Whether the search gets to the shard before the disk has answered.
fn a_search_gets_in_behind_a_document(node: &NodeServiceImpl, number: usize) -> bool {
    let (arrived, writes) = channel();
    let writer = node.clone();
    std::thread::spawn(move || {
        append_rows(&writer, &format!("late{number}-"), 1);
        let _ = arrived.send(());
    });
    // Time to take the lock. A writer that waits for the disk has it by then.
    let _ = writes.recv_timeout(Duration::from_millis(200));
    let (got_in, search) = channel();
    let reader = node.clone();
    std::thread::spawn(move || {
        drop(crate::node::read_shard(&reader.state));
        let _ = got_in.send(());
    });
    search.recv_timeout(Duration::from_secs(20)).is_ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn documents_and_searches_go_on_while_the_disk_takes_a_new_segment() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("flush-waits");
        append_rows(&node, "row", 6);
        let index_path = config.index_path.clone().unwrap();
        let root = crate::node::segments_root(&index_path);
        let waits = Arc::new(AtomicUsize::new(0));
        let (tell, told) = channel();
        let (searched, number) = (node.clone(), Arc::clone(&waits));
        let catalog = root.clone();
        let look = move |path: &Path| {
            if !path.starts_with(&catalog) {
                return;
            }
            let number = number.fetch_add(1, Ordering::Relaxed);
            let gets_in = a_search_gets_in_behind_a_document(&searched, number);
            tell.send((path.to_path_buf(), gets_in)).unwrap();
        };
        watched(look, || node.flush_index()).unwrap();

        let seen: Vec<_> = told.try_iter().collect();
        let held: Vec<_> = seen.iter().filter(|(_, gets_in)| !gets_in).collect();
        assert!(held.is_empty(), "searches waited for the disk: {held:?}");
        let (last, _) = seen.last().unwrap();
        assert_eq!(*last, root, "the list of segments is the last of them");
        let rows = 6 + waits.load(Ordering::Relaxed);
        while served_texts(&node).len() < rows {
            std::thread::sleep(Duration::from_millis(10));
        }
        node.flush_index().unwrap();
        assert_eq!(served_texts(&node).len(), rows);
        drop(node);
        let reopened = NodeServiceImpl::open(config, None).unwrap();
        assert_eq!(served_texts(&reopened).len(), rows);
        drop(reopened);
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    })
    .await
    .unwrap();
}
