//! Cancellation of the streaming BM25 scan without a race: what the pump does
//! with the request leg, what the scan's hook answers and what the scan
//! certifies for a cancel flag it is handed, and a whole stream whose `Stop`
//! is read while the scan is held open.

use super::*;
use crate::pb::{FloorUpdate, StopBm25Query, TermStatsRequest};
use crate::postings::{AnalyzedDoc, Bm25Store};
use bm25_query_stream_request::Payload as Inbound;
use bm25_query_stream_response::Payload as Outbound;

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

/// `rows` documents that all hold `rust`.
fn shard(rows: u32) -> NodeServiceImpl {
    let mut store = Bm25Store::new();
    for row in 0..rows {
        let terms = vec![("rust".to_string(), 1, Vec::new())];
        let text = format!("document {row}");
        store.add_document(row, text, AnalyzedDoc::body(terms, 1));
    }
    NodeServiceImpl::new(None, Default::default()).with_bm25(Some(Bm25Shard::Building(store)))
}

/// A top-`k` query for `rust` under the shard's own statistics.
async fn rust_query(service: &NodeServiceImpl, k: u32) -> Bm25QueryRequest {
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
        k,
        global_doc_count: stats.doc_count,
        global_total_doc_length: stats.total_doc_length,
        global_doc_frequencies: stats.doc_frequencies,
        expected_stats_epoch: stats.stats_epoch,
        expected_stats_incarnation: stats.stats_incarnation,
        ..Default::default()
    }
}

type ResponseLeg = BacklogRx<Bm25QueryStreamResponse>;

/// Read the response leg to its end and return its one certificate with the
/// number of candidate batches before it, having checked that nothing else
/// precedes the certificate and nothing follows it.
async fn terminal(rx: &mut ResponseLeg) -> (Bm25StreamCompletion, usize) {
    let (mut terminal, mut batches) = (None, 0);
    while let Some(message) = rx.recv().await {
        assert!(terminal.is_none(), "nothing follows the certificate");
        match message.unwrap().payload {
            Some(Outbound::Completion(done)) => terminal = Some(done),
            Some(Outbound::CandidateBatch(_)) => batches += 1,
            other => panic!("unexpected stream message: {other:?}"),
        }
    }
    (terminal.expect("terminal certificate"), batches)
}

/// Scan a three-row shard with the cancel flag as given.
async fn certificate(cancelled: bool) -> Bm25StreamCompletion {
    let service = shard(3);
    let request = rust_query(&service, 2).await;
    let (tx, mut rx) = backlog(&StreamBacklog::default());
    let (_floor_tx, floor_rx) = watch::channel(f32::NEG_INFINITY);
    let cancelled = Arc::new(AtomicBool::new(cancelled));
    scan_and_certify(service, request, tx, cancelled, floor_rx).await;
    terminal(&mut rx).await.0
}

#[tokio::test]
async fn a_raised_flag_is_never_certified() {
    let done = certificate(true).await;
    assert_eq!(done.status, crate::pb::QueryStatus::Warn as i32);
    assert!(done.response.is_none(), "a stopped scan has no response");
}

#[tokio::test]
async fn an_uncancelled_scan_certifies_its_response() {
    let done = certificate(false).await;
    assert!(done.certified());
    assert!(!done.scoring_fingerprint.is_empty());
    let response = done.response.expect("certified response");
    assert_eq!(response.hits.len(), 2);
    assert_eq!(done.candidates_emitted, 2);
}

/// What the scan's hook answers at a poll, and the cancel flag it leaves
/// behind, with the flag and the response leg as given.
fn hook_poll(cancelled: bool, leg_open: bool) -> (Option<f32>, bool) {
    let (tx, rx) = backlog(&StreamBacklog::default());
    let _leg = leg_open.then_some(rx);
    let (_floor_tx, floor_rx) = watch::channel(f32::NEG_INFINITY);
    let flag = Arc::new(AtomicBool::new(cancelled));
    let mut hook = floor_hook(&shard(3), tx, Arc::clone(&flag), floor_rx);
    (hook(None), flag.load(AtomicOrdering::Acquire))
}

/// A stopped stream, like one whose client is gone, floors its scan at
/// infinity, which ends a block-max scan at the poll that reads it.
#[test]
fn the_hook_floors_a_stopped_scan_at_infinity() {
    assert_eq!(hook_poll(true, true), (Some(f32::INFINITY), true));
    assert_eq!(hook_poll(false, false), (Some(f32::INFINITY), true));
    assert_eq!(hook_poll(false, true), (None, false));
}

/// Matching rows for three candidate batches. Over a leg that holds the scan
/// while one message is unread, it cannot send the third until the test has
/// taken the second. A building shard has no block-max surface, so its scan
/// never polls the hook and emits every batch however early the flag is
/// raised.
const THREE_BATCHES: u32 = 11_000;

/// Bounds a wait that a correct handler ends at once, so a broken one fails
/// the test instead of hanging it.
const PUMP_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// The whole handler, with `Stop` read while the scan is provably unfinished:
/// the flag the pump raises is the one the scan certifies against.
#[tokio::test]
async fn a_stop_read_during_the_scan_ends_in_an_incomplete_certificate() {
    let service = shard(THREE_BATCHES);
    let request = rust_query(&service, THREE_BATCHES).await;
    let (leg, inbound) = mpsc::channel(2);
    let (tx, mut rx) = held_backlog(1);
    leg.send(frame(Inbound::Start(request))).await.unwrap();
    let stream = tokio::spawn(run_query_stream(service, ReceiverStream::new(inbound), tx));

    // The first batch shows the scan is under way, and its third is still unsent.
    let first = tokio::time::timeout(PUMP_WAIT, rx.recv()).await;
    let first = first.expect("the scan started").expect("first batch");
    let first = first.unwrap().payload;
    assert!(matches!(first, Some(Outbound::CandidateBatch(_))));
    leg.send(frame(Inbound::Stop(StopBm25Query {})))
        .await
        .unwrap();
    // The pump lets go of the request leg only after it has raised the flag.
    tokio::time::timeout(PUMP_WAIT, leg.closed())
        .await
        .expect("the pump read Stop");

    let rest = tokio::time::timeout(PUMP_WAIT, terminal(&mut rx)).await;
    let (done, later_batches) = rest.expect("the scan ended");
    assert_eq!(
        later_batches, 2,
        "the scan was held open by its third batch"
    );
    assert_eq!(done.status, crate::pb::QueryStatus::Warn as i32);
    assert!(done.response.is_none(), "a stopped scan has no response");
    stream.await.unwrap();
}
