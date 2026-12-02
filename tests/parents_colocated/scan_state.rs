//! A scan's answer is for the shard state it ran over: it comes from the
//! guard the scan holds, so a row that arrives while scans run waits for
//! them and changes only the next answer. A frozen tail keeps its mark.

use super::fleet::*;
use super::*;

use std::time::Duration;

use pipestream_search::pb::stream_search_response::Payload;
use pipestream_search::pb::StreamSearchResponse;
use pipestream_search::postings::Bm25Store;
use pipestream_search::segmented::SegmentedShard;
use tonic::Streaming;

/// Sealed segments a held scan walks; it sleeps before each one.
const SEGMENTS: usize = 3;

/// Read `scan` up to its next batch: it has walked one more segment and
/// still holds its guard.
async fn next_batch(scan: &mut Streaming<StreamSearchResponse>) {
    while let Some(frame) = scan.message().await.unwrap() {
        if matches!(frame.payload, Some(Payload::Batch(_))) {
            return;
        }
    }
    panic!("the scan ended before another batch");
}

/// Read `scan` to its end: its answer.
async fn answer(mut scan: Streaming<StreamSearchResponse>) -> bool {
    let mut answer = None;
    while let Some(frame) = scan.message().await.unwrap() {
        if let Some(Payload::Summary(summary)) = frame.payload {
            answer = Some(summary.parents_colocated);
        }
    }
    answer.expect("a summary")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_arrives_while_scans_run_changes_the_next_answer_not_theirs() {
    let dir = tempdir("held-scans");
    let config = shard_config(Some(&dir.join("shard-0.tv")), 0);
    let node =
        NodeServiceImpl::new(None, config).with_stream_poll_delay(Duration::from_millis(200));
    let (addr, handle) = pipestream_search::harness::serve_node(node).await;
    let mut shard = calibrated(addr, handle).await;
    for row in 0..4 * SEGMENTS {
        shard.chunk(row as u64 % 4, true, row).await;
        if row % 4 == 3 {
            shard.client.flush(FlushRequest {}).await.unwrap();
        }
    }

    // Two scans hold the shard, the second a segment behind the first.
    let mut first = stream_scan(&mut shard.client.clone(), true).await;
    next_batch(&mut first).await;
    let mut second = stream_scan(&mut shard.client.clone(), true).await;
    next_batch(&mut second).await;
    // A raw lineage row arrives and waits behind both.
    let mut writer = shard.client.clone();
    let text = "raw chunk court".to_string();
    let raw_row =
        tokio::spawn(async move { append(&mut writer, text, Some(parent_id(9)), None).await });
    // The first scan ends while the second still holds the shard. An
    // answer read again after the scan would queue behind the waiting row
    // and see it.
    assert!(answer(first).await, "the first scan answers for its rows");
    assert!(answer(second).await, "and so does the second");
    raw_row.await.unwrap();
    assert_eq!(
        shard_answers(&mut shard.client, true).await,
        [false, false],
        "the next scans hold the raw row"
    );
    shard.handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_frozen_tail_keeps_its_scattered_mark() {
    let dir = tempdir("frozen-part");
    let document = AnalyzedDoc::body(vec![("opinion".into(), 1, vec![(0, 7)])], 1);
    let mut shard = SegmentedShard::open(dir.join("catalog"), Bm25Store::new()).unwrap();
    shard
        .add_document(0, "opinion".into(), document, None)
        .unwrap();
    assert!(shard.parents_colocated(), "nothing is marked yet");
    shard.note_scattered_parent();
    assert!(!shard.parents_colocated(), "the tail is marked");

    // Freezing moves the mark with the rows: the frozen part carries it
    // and the fresh tail behind it starts clean.
    shard.freeze_tail(Bm25Store::new(), 1).unwrap();
    assert_eq!(shard.frozen_parents_colocated(), Some(false));
    assert!(!shard.parents_colocated(), "the frozen part still counts");
    let _ = std::fs::remove_dir_all(&dir);
}
