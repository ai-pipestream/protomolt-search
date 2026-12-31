//! Tries that come late, and calls that begin while the log is written anew.

use super::*;
use crate::compaction::segment_staging_hook::{install_at, Point};

fn documents(rows: std::ops::Range<u64>) -> Vec<AddDocumentsRequest> {
    rows.map(document).collect()
}

/// The process that knew the writer is gone, so only the log can say that a later try came.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_try_that_was_held_up_over_a_restart_is_refused() {
    let dir = directory("again-late");
    let index = dir.join("shard");
    let node = open_node(&index).await;
    configure(&node.1).await.unwrap();
    let mut client = client_of(&node.1).await.unwrap();
    for (number, first_try, rows) in [(1, 0, 0..BEFORE), (2, 1, 0..ALL)] {
        let (open, sent) = named(number, first_try, documents(rows));
        drop(open);
        client.add_documents(sent).await.unwrap();
    }
    let node = pass(Between::Restart, &index, node).await;
    let mut client = client_of(&node.1).await.unwrap();
    for (number, first_try) in [(1, 0), (2, 1)] {
        let (open, sent) = named(number, first_try, documents(0..ALL));
        drop(open);
        let late = client.add_documents(sent).await.unwrap_err();
        assert_eq!(late.code(), Code::Aborted, "{number}: {late}");
    }
    assert_eq!(stored(&node.0).await, ALL);
    node.2.abort();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The compaction finds its rows behind the point where it began to read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_that_began_during_a_compaction_can_come_again() {
    let dir = directory("again-meanwhile");
    let index = dir.join("shard");
    let node = open_node(&index).await;
    configure(&node.1).await.unwrap();
    let mut client = client_of(&node.1).await.unwrap();
    let (open, sent) = named(1, 0, documents(5..9));
    drop(open);
    client.add_documents(sent).await.unwrap();

    let mut writer = client.clone();
    let runtime = tokio::runtime::Handle::current();
    install_at(Point::LiveWalSyncing, index.clone(), move |_| {
        let (open, sent) = named(2, 0, documents(0..BEFORE));
        drop(open);
        let added = runtime.block_on(writer.add_documents(sent));
        added.map(drop).map_err(|error| error.to_string())
    });
    let node = pass(Between::CompactionBeside, &index, node).await;
    let (open, sent) = named(3, 2, documents(0..ALL));
    drop(open);
    let answer = client.add_documents(sent).await.unwrap().into_inner();
    assert_eq!(
        (answer.already_stored, answer.added),
        (BEFORE, ALL - BEFORE)
    );
    node.2.abort();
    std::fs::remove_dir_all(&dir).unwrap();
}
