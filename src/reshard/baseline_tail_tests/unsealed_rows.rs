//! A source that keeps writing has rows it has not sealed yet, and the
//! kernel gets its log in pieces: the baseline leaves those rows to the
//! tail, whole.

use super::*;
use crate::compaction::segment_staging_hook::{install_at, Point};
use crate::pb::{DeleteDocumentsRequest, GetDocumentsRequest, HealthRequest};
use crate::reshard::bucket_of;

/// More text than the log's write buffer holds: the document is on disk
/// when its append returns, whatever is still buffered before and after.
fn past_the_buffer(row: usize) -> String {
    format!("document {row} ").repeat(4_000)
}

/// Two rounds of the tail, then the text of every document and the number
/// of vectors the children hold.
async fn tailed(source: &Source, baseline: &StableReshardOutput) -> (Vec<String>, u64) {
    let mut state = source.live_tail(baseline).await;
    for round in ["first", "second"] {
        let caught_up = catch_up_children_once(&state).await;
        state = caught_up.unwrap_or_else(|refusal| panic!("the {round} round: {refusal}"));
    }
    let (mut texts, mut vectors) = (Vec::new(), 0);
    for child in &state.children {
        let mut client = NodeServiceClient::connect(child.addr.clone())
            .await
            .unwrap();
        let health = client.health(HealthRequest {}).await.unwrap().into_inner();
        vectors += health.num_vectors;
        let request = GetDocumentsRequest {
            doc_ids: (child.slot_offset..child.slot_offset + health.document_slots).collect(),
            ..Default::default()
        };
        let held = client.get_documents(request).await.unwrap().into_inner();
        texts.extend(held.documents.into_iter().map(|document| document.text));
    }
    texts.sort();
    (texts, vectors)
}

fn small(rows: impl IntoIterator<Item = usize>) -> Vec<String> {
    let rows = rows.into_iter();
    rows.map(|row| format!("document {row}")).collect()
}

#[tokio::test]
async fn a_row_whose_vector_follows_the_cutoff_reaches_its_child_whole() {
    for sealed in [0, 3] {
        let scratch = Scratch::new(&format!("half-row-{sealed}"));
        let mut source = Source::start(&scratch).await;
        if sealed > 0 {
            source.write(0..sealed).await;
        }
        source.add_document(sealed, past_the_buffer(sealed)).await;
        let baseline = source.baseline(&scratch, || {}).await.unwrap();
        source.add_vector(sealed).await;
        source.client.flush(FlushRequest {}).await.unwrap();

        let written = [small(0..sealed), vec![past_the_buffer(sealed)]].concat();
        let held = tailed(&source, &baseline).await;
        assert_eq!(held, (written, sealed as u64 + 1), "{sealed} rows sealed");
    }
}

/// The vector that stands in for the one of a deleted document has no routing key, and
/// a baseline needs none for a row that is gone.
#[tokio::test]
async fn a_baseline_reads_past_a_document_that_was_given_up() {
    let scratch = Scratch::new("given-up-row");
    let mut source = Source::start(&scratch).await;
    source.write(0..2).await;
    source.add_document(2, "document 2".to_string()).await;
    let request = DeleteDocumentsRequest {
        doc_ids: vec![2],
        ..Default::default()
    };
    source.client.delete_documents(request).await.unwrap();
    source.write(3..5).await;
    let baseline = source.baseline(&scratch, || {}).await.unwrap();
    let state = source.live_tail(&baseline).await;
    let mut rows = 0;
    for child in &state.children {
        let mut client = NodeServiceClient::connect(child.addr.clone())
            .await
            .unwrap();
        let health = client.health(HealthRequest {}).await.unwrap().into_inner();
        assert_eq!(health.num_vectors, health.document_slots);
        rows += health.live_docs;
    }
    assert_eq!(rows, 4);
}

/// Every bucket of the log has a buffer of its own, so a later row can be
/// on disk before an earlier one.
#[tokio::test]
async fn a_row_on_disk_before_an_earlier_one_does_not_stop_the_baseline() {
    let scratch = Scratch::new("buffered-row");
    let mut source = Source::start(&scratch).await;
    source.write(0..3).await;
    assert_ne!(bucket_of(3, 8), bucket_of(4, 8), "one buffer holds both");
    source.add_document(3, "document 3".to_string()).await;
    source.add_vector(3).await;
    source.add_document(4, past_the_buffer(4)).await;
    let baseline = source.baseline(&scratch, || {}).await;
    source.add_vector(4).await;
    source.client.flush(FlushRequest {}).await.unwrap();

    let baseline = baseline.expect("the source is healthy");
    let written = [small(0..4), vec![past_the_buffer(4)]].concat();
    assert_eq!(tailed(&source, &baseline).await, (written, 5));
}

/// A busy source can have far more rows behind the cutoff than before it.
/// The baseline ends there and does not read them: here the last one
/// cannot be read.
#[tokio::test]
async fn a_baseline_leaves_the_rows_behind_its_cutoff_unread() {
    let scratch = Scratch::new("unread");
    let mut source = Source::start(&scratch).await;
    source.write(0..3).await;
    let bucket = bucket_of(3, 8);
    let last = (4..).find(|&row| bucket_of(row, 8) == bucket).unwrap();
    for row in 3..=last {
        let row = row as usize;
        source.add_document(row, past_the_buffer(row)).await;
    }
    let file = crate::wal::bucket_path(&source.generation, bucket as u32);
    let mut bytes = std::fs::read(&file).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(&file, bytes).unwrap();

    let baseline = source.baseline(&scratch, || {}).await.unwrap();
    assert_eq!(rows_in(&baseline), 3);
}

/// A source that stops before it seals a row cuts the row from its log
/// and gives its clocks to the next one.
#[tokio::test]
async fn a_row_its_source_lost_in_a_crash_is_not_in_the_children() {
    let scratch = Scratch::new("crash");
    let mut source = Source::start(&scratch).await;
    source.write(0..3).await;
    source.add_document(3, "document 3".to_string()).await;
    source.add_vector(3).await;
    let stops = |_: &NodeServiceImpl| Err("the process ends here".to_string());
    install_at(Point::FlushSynced, scratch.0.join("source.tv"), stops);
    let stopped = source.client.flush(FlushRequest {}).await.unwrap_err();
    assert!(stopped.message().contains("ends here"), "{stopped}");
    let baseline = source.baseline(&scratch, || {}).await.unwrap();

    let mut restarted = Source::open(&scratch).await;
    restarted.write(4..5).await;
    assert_eq!(
        tailed(&restarted, &baseline).await,
        (small([0, 1, 2, 4]), 4)
    );
}

/// The catalog names the rows the log has to hold. A log that lost their
/// marker is not taken for one that ends earlier.
#[tokio::test]
async fn a_log_that_does_not_reach_what_its_catalog_sealed_is_refused() {
    let scratch = Scratch::new("lost-marker");
    let mut source = Source::start(&scratch).await;
    source.write(0..3).await;
    std::fs::write(crate::wal::markers_path(&source.generation), []).unwrap();
    let refused = source.baseline(&scratch, || {}).await.err();
    let refused = refused.expect("three sealed rows have no marker");
    assert!(refused.contains("seals 3 rows"), "{refused}");
}
