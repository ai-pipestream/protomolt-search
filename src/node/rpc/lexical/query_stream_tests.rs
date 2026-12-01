//! Cancellation of the streaming BM25 scan, taken apart so neither half
//! races the other: what the pump does with the request leg, and what the
//! scan certifies for a cancel flag it is handed.

use super::*;
use crate::pb::{FloorUpdate, StopBm25Query, TermStatsRequest};
use crate::postings::{AnalyzedDoc, Bm25Store};
use bm25_query_stream_request::Payload as Inbound;

type Frame = Result<Bm25QueryStreamRequest, Status>;

fn frame(payload: Inbound) -> Frame {
    Ok(Bm25QueryStreamRequest {
        payload: Some(payload),
    })
}

fn raise(floor: f32) -> Frame {
    frame(Inbound::FloorUpdate(FloorUpdate { floor }))
}

/// Run the pump over `frames` to the end of the leg; returns the cancel flag
/// and the floor it left behind.
async fn pump(frames: Vec<Frame>) -> (bool, f32) {
    let (floor_tx, floor_rx) = watch::channel(f32::NEG_INFINITY);
    let cancelled = Arc::new(AtomicBool::new(false));
    pump_floors(tokio_stream::iter(frames), floor_tx, Arc::clone(&cancelled)).await;
    let floor = *floor_rx.borrow();
    (cancelled.load(AtomicOrdering::Acquire), floor)
}

#[tokio::test]
async fn stop_raises_the_cancel_flag_and_ends_the_pump() {
    let stop = frame(Inbound::Stop(StopBm25Query {}));
    let (cancelled, floor) = pump(vec![raise(0.5), raise(0.25), stop, raise(9.0)]).await;
    assert!(cancelled);
    assert_eq!(floor, 0.5, "only raises land, and none after Stop");
}

/// Losing the request leg is not a cancellation: the scan it feeds still
/// runs to a complete certificate.
#[tokio::test]
async fn a_closed_or_broken_request_leg_does_not_cancel() {
    assert_eq!(pump(vec![raise(0.5)]).await, (false, 0.5));
    let broken = Err(Status::unavailable("request leg broke"));
    assert_eq!(
        pump(vec![raise(0.5), broken, raise(9.0)]).await,
        (false, 0.5)
    );
}

/// Three documents, two of which hold `rust`.
fn shard() -> NodeServiceImpl {
    let mut store = Bm25Store::new();
    for (row, terms) in [
        &["rust", "search"],
        &["rust", "systems"],
        &["query", "search"],
    ]
    .into_iter()
    .enumerate()
    {
        let terms = terms
            .iter()
            .map(|term| (term.to_string(), 1, Vec::new()))
            .collect();
        let text = format!("document {row}");
        store.add_document(row as u32, text, AnalyzedDoc::body(terms, 2));
    }
    NodeServiceImpl::new(None, Default::default()).with_bm25(Some(Bm25Shard::Building(store)))
}

/// A top-2 query for `rust` under the shard's own statistics.
async fn rust_query(service: &NodeServiceImpl) -> Bm25QueryRequest {
    let stats = NodeService::term_stats(
        service,
        Request::new(TermStatsRequest {
            terms: vec!["rust".into()],
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .into_inner();
    Bm25QueryRequest {
        terms: vec!["rust".into()],
        k: 2,
        global_doc_count: stats.doc_count,
        global_total_doc_length: stats.total_doc_length,
        global_doc_frequencies: stats.doc_frequencies,
        expected_stats_epoch: stats.stats_epoch,
        expected_stats_incarnation: stats.stats_incarnation,
        ..Default::default()
    }
}

/// Scan the shard with the cancel flag as given and return the one terminal
/// certificate, having checked that nothing follows it.
async fn certificate(cancelled: bool) -> Bm25StreamCompletion {
    let service = shard();
    let request = rust_query(&service).await;
    let (tx, mut rx) = mpsc::channel(64);
    let (_floor_tx, floor_rx) = watch::channel(f32::NEG_INFINITY);
    let cancelled = Arc::new(AtomicBool::new(cancelled));
    scan_and_certify(service, request, tx, cancelled, floor_rx).await;
    let mut terminal = None;
    while let Some(message) = rx.recv().await {
        if let Some(bm25_query_stream_response::Payload::Completion(done)) =
            message.unwrap().payload
        {
            assert!(terminal.replace(done).is_none(), "one certificate only");
        } else {
            assert!(terminal.is_none(), "nothing follows the certificate");
        }
    }
    terminal.expect("terminal certificate")
}

#[tokio::test]
async fn a_scan_that_saw_the_cancel_flag_certifies_nothing() {
    let done = certificate(true).await;
    assert!(!done.completed);
    assert!(done.response.is_none(), "a stopped scan has no response");
}

#[tokio::test]
async fn an_uncancelled_scan_certifies_its_response() {
    let done = certificate(false).await;
    assert!(done.completed);
    assert!(!done.scoring_fingerprint.is_empty());
    let response = done.response.expect("certified response");
    assert_eq!(response.hits.len(), 2);
    assert_eq!(done.candidates_emitted, 2);
}
