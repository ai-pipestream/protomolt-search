//! A scan's answer is for the shard state it ran over: a row that arrives
//! while it runs waits for it and changes the next answer, and a seal in
//! flight still counts the rows it froze.

use super::fleet::*;
use super::*;

use std::time::Duration;

use pipestream_search::pb::stream_search_response::Payload;
use pipestream_search::postings::Bm25Store;
use pipestream_search::segmented::SegmentedShard;

/// Sealed segments the held scan walks; it sleeps before each one.
const SEGMENTS: usize = 3;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_arrives_during_a_scan_changes_the_next_answer_not_this_one() {
    let dir = tempdir("held-scan");
    let config = shard_config(Some(&dir.join("shard-0.tv")), 0);
    let node =
        NodeServiceImpl::new(None, config).with_stream_poll_delay(Duration::from_millis(150));
    let (addr, handle) = pipestream_search::harness::serve_node(node).await;
    let mut shard = calibrated(addr, handle).await;
    for row in 0..4 * SEGMENTS {
        shard.chunk(row as u64 % 4, true, row).await;
        if row % 4 == 3 {
            shard.client.flush(FlushRequest {}).await.unwrap();
        }
    }

    let mut scan = stream_scan(&mut shard.client.clone(), true).await;
    let (mut batches, mut raw_row, mut answer) = (0, None, None);
    while let Some(frame) = scan.message().await.unwrap() {
        match frame.payload {
            Some(Payload::Batch(_)) => {
                batches += 1;
                if batches == 1 {
                    // The scan is past its first segment: a raw lineage
                    // row arrives.
                    let mut writer = shard.client.clone();
                    let text = "raw chunk court".to_string();
                    raw_row = Some(tokio::spawn(async move {
                        append(&mut writer, text, Some(parent_id(9)), None).await
                    }));
                } else if batches == 2 {
                    // One more segment, and the sleep before it, are left.
                    let raw_row = raw_row.as_ref().unwrap();
                    assert!(!raw_row.is_finished(), "the row waits for the scan");
                }
            }
            Some(Payload::Summary(summary)) => answer = Some(summary.parents_colocated),
            _ => {}
        }
    }
    assert_eq!(batches, SEGMENTS, "one batch per sealed segment");
    assert_eq!(answer, Some(true), "the scan answers for the rows it held");
    raw_row.unwrap().await.unwrap();
    assert_eq!(
        shard_answers(&mut shard.client, true).await,
        [false, false],
        "the next scans hold the raw row"
    );
    shard.handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_seal_in_flight_still_counts_the_raw_row_it_froze() {
    let dir = tempdir("frozen-part");
    let document = AnalyzedDoc::body(vec![("opinion".into(), 1, vec![(0, 7)])], 1);
    let mut shard = SegmentedShard::open(dir.join("catalog"), Bm25Store::new()).unwrap();
    shard
        .add_document(0, "opinion".into(), document, None)
        .unwrap();
    assert!(shard.parents_colocated(), "no raw lineage row yet");
    shard.note_scattered_parent();
    assert!(!shard.parents_colocated(), "the tail holds one");

    // The seal freezes the tail: the row is served from the frozen part,
    // and the fresh tail behind it holds none.
    shard.freeze_tail(Bm25Store::new(), 1).unwrap();
    assert_eq!(shard.frozen_parents_colocated(), Some(false));
    assert!(!shard.parents_colocated(), "the frozen part serves it");
    let _ = std::fs::remove_dir_all(&dir);
}
