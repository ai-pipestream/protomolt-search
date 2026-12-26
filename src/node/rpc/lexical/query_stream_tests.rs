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
    scan_and_certify(service, Bm25Start::Query(request), tx, cancelled, floor_rx).await;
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

/// Where the hook notes the shard's own floor, before the first row.
fn no_floor() -> Arc<AtomicU32> {
    Arc::new(AtomicU32::new(f32::NEG_INFINITY.to_bits()))
}

/// What the scan's hook answers at a poll, and the cancel flag it leaves
/// behind, with the flag and the response leg as given.
fn hook_poll(cancelled: bool, leg_open: bool) -> (Option<f32>, bool) {
    let (tx, rx) = backlog(&StreamBacklog::default());
    let _leg = leg_open.then_some(rx);
    let (_floor_tx, floor_rx) = watch::channel(f32::NEG_INFINITY);
    let flag = Arc::new(AtomicBool::new(cancelled));
    let mut hook = floor_hook(&shard(3), tx, Arc::clone(&flag), floor_rx, no_floor());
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

/// A raise that finds something waiting on the response leg goes out at a
/// later poll, although the scan's own k-th best has not risen since.
#[test]
fn a_raise_that_finds_the_leg_busy_is_sent_later() {
    let (tx, mut rx) = backlog(&StreamBacklog::default());
    let (_floor_tx, floor_rx) = watch::channel(f32::NEG_INFINITY);
    let mut hook = floor_hook(&shard(3), tx.clone(), Arc::default(), floor_rx, no_floor());
    let waiting = Bm25QueryStreamResponse::default();
    tx.send(waiting.clone()).unwrap();
    hook(Some(1.5));
    assert_eq!(rx.try_recv().unwrap().unwrap(), waiting);
    assert!(rx.try_recv().is_none(), "nothing waits behind a busy leg");

    hook(Some(1.5));
    let sent = rx.try_recv().expect("the raise was not lost").unwrap();
    let raise = Outbound::FloorUpdate(FloorUpdate { floor: 1.5 });
    assert_eq!(sent.payload, Some(raise));
    hook(Some(1.5));
    assert!(rx.try_recv().is_none(), "a raise is sent once");
}

/// The rows that wait are trimmed by the floor the scan tells its hook.
#[test]
fn the_hook_notes_the_shards_own_floor() {
    let (tx, _rx) = backlog(&StreamBacklog::default());
    let (_floor_tx, floor_rx) = watch::channel(f32::NEG_INFINITY);
    let own_floor = no_floor();
    let mut hook = floor_hook(
        &shard(3),
        tx,
        Arc::default(),
        floor_rx,
        Arc::clone(&own_floor),
    );
    for (told, noted) in [(Some(1.5), 1.5), (None, 1.5), (Some(2.5), 2.5)] {
        hook(told);
        assert_eq!(
            f32::from_bits(own_floor.load(AtomicOrdering::Acquire)),
            noted
        );
    }
}

/// The hook reads the floors as they come, and keeps the last one after the
/// request leg closed.
#[test]
fn the_hook_answers_the_last_floor_after_the_leg_closed() {
    let (tx, _rx) = backlog(&StreamBacklog::default());
    let (floor_tx, floor_rx) = watch::channel(f32::NEG_INFINITY);
    let mut hook = floor_hook(&shard(3), tx, Arc::default(), floor_rx, no_floor());
    assert_eq!(hook(None), None);
    floor_tx.send(0.5).unwrap();
    assert_eq!(hook(None), Some(0.5));
    floor_tx.send(0.75).unwrap();
    drop(floor_tx);
    assert_eq!(hook(None), Some(0.75));
    assert_eq!(hook(None), Some(0.75));
}

/// A k-th best at or under the shared floor raises nobody's, so it stays
/// here; the first one over it goes out.
#[test]
fn a_kth_best_the_shared_floor_beats_is_not_sent() {
    let (tx, mut rx) = backlog(&StreamBacklog::default());
    let (floor_tx, floor_rx) = watch::channel(f32::NEG_INFINITY);
    let own_floor = no_floor();
    let mut hook = floor_hook(
        &shard(3),
        tx,
        Arc::default(),
        floor_rx,
        Arc::clone(&own_floor),
    );
    hook(Some(0.5));
    let raise = |floor| Some(Outbound::FloorUpdate(FloorUpdate { floor }));
    assert_eq!(rx.try_recv().unwrap().unwrap().payload, raise(0.5));

    floor_tx.send(2.0).unwrap();
    assert_eq!(hook(Some(1.0)), Some(2.0));
    // The rows that wait here go by the shard's own floor, sent or not.
    assert_eq!(f32::from_bits(own_floor.load(AtomicOrdering::Acquire)), 1.0);
    assert_eq!(hook(Some(2.0)), Some(2.0));
    assert!(rx.try_recv().is_none(), "nothing the coordinator can use");
    assert_eq!(hook(Some(2.5)), Some(2.0));
    assert_eq!(rx.try_recv().unwrap().unwrap().payload, raise(2.5));
}

/// Matching rows, and a `k`, for more than three candidate batches. Over a leg
/// that holds the scan while one message is unread, it cannot send the third
/// until the test has taken the second, and it offers nothing after the poll
/// that reads the flag.
const OVER_THREE_BATCHES: u32 = 11_000;

/// Bounds a wait that a correct handler ends at once, so a broken one fails
/// the test instead of hanging it.
const PUMP_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// The whole handler, with `Stop` read while the scan is provably unfinished:
/// the flag the pump raises is the one the scan certifies against.
#[tokio::test]
async fn a_stop_read_during_the_scan_ends_in_an_incomplete_certificate() {
    let service = shard(OVER_THREE_BATCHES);
    let request = rust_query(&service, OVER_THREE_BATCHES).await;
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
    assert!(
        later_batches <= 2,
        "the stopped scan went on to its fourth batch"
    );
    assert_eq!(done.status, crate::pb::QueryStatus::Warn as i32);
    assert!(done.response.is_none(), "a stopped scan has no response");
    stream.await.unwrap();
}

/// Candidates that better ones pushed out of the shard's best before the
/// client read them are taken back, and not counted as sent.
#[tokio::test]
async fn unread_candidates_go_once_better_ones_came() {
    use crate::bm25::CandidateSink;
    const K: u32 = 1000;
    const ROWS: u32 = 200_000;
    let budget = StreamBacklog::default();
    let (tx, mut rx) = backlog(&budget);
    let cancelled = AtomicBool::new(false);
    let own_floor = no_floor();
    let mut batches = CandidateBatches::new(&tx, &cancelled, 7, K as usize, own_floor.clone());
    for doc in 0..ROWS {
        batches.offer(doc, doc as f32);
        // The scan knows of every row it offered.
        let kth = (doc + 1).checked_sub(K);
        raise_floor_cell(&own_floor, kth.map_or(f32::NAN, |kth| kth as f32));
        assert!(budget.used() <= STARTS_AT_ONCE);
    }
    batches.finish();
    let emitted = batches.emitted;
    drop(tx);
    let mut read = Vec::new();
    while let Some(message) = rx.recv().await {
        let Some(Outbound::CandidateBatch(batch)) = message.unwrap().payload else {
            unreachable!("a candidate batch");
        };
        let rows = batch.candidates.chunks(RECORD).map(|row| {
            let (id, _) = row.split_at(8);
            u64::from_le_bytes(id.try_into().unwrap()) - 7
        });
        read.extend(rows);
    }
    assert_eq!(emitted, read.len() as u64);
    let best: Vec<u64> = (u64::from(ROWS - K)..u64::from(ROWS)).collect();
    assert!(read.ends_with(&best));
}

/// One stream over `budget` for the best `k` rows of a three-row shard, as
/// its client opened it.
async fn opened(
    budget: &StreamBacklog,
    k: u32,
) -> (
    mpsc::Sender<Result<Bm25QueryStreamRequest, Status>>,
    ResponseLeg,
    tokio::task::JoinHandle<()>,
) {
    let service = shard(3);
    let request = rust_query(&service, k).await;
    let (leg, inbound) = mpsc::channel(2);
    let start = bm25_query_stream_request::Payload::Start(request);
    let start = Bm25QueryStreamRequest {
        payload: Some(start),
    };
    leg.send(Ok(start)).await.unwrap();
    let (tx, rx) = backlog(budget);
    let stream = tokio::spawn(run_query_stream(service, ReceiverStream::new(inbound), tx));
    (leg, rx, stream)
}

/// A search for very many rows starts once there is room for them.
#[tokio::test(start_paused = true)]
async fn a_very_deep_search_waits_for_room_and_is_answered() {
    let deep = 2 * STARTS_AT_ONCE as u32 / RECORD as u32;
    let budget = StreamBacklog::new(2 * STARTS_AT_ONCE);
    let (other, _rx) = backlog::<Bm25QueryStreamResponse>(&budget);
    let room = other.make_room(u64::MAX).await.unwrap();
    let (more, _rx) = backlog::<Bm25QueryStreamResponse>(&budget);
    let _room = more.make_room(u64::MAX).await.unwrap();
    let (_leg, mut rx, stream) = opened(&budget, deep).await;
    let early = tokio::time::timeout(PUMP_WAIT, rx.recv()).await;
    assert!(early.is_err(), "there is no room yet: {early:?}");
    drop(room);
    let (done, _) = terminal(&mut rx).await;
    assert_eq!(done.response.expect("an answer").hits.len(), 3);
    stream.await.unwrap();
}

/// The stream watches its client until everything is read.
#[tokio::test(start_paused = true)]
async fn a_client_that_stopped_reading_loses_its_answer_when_memory_is_short() {
    let budget = StreamBacklog::letting_go_after(8, PUMP_WAIT);
    let (_leg, mut rx, stream) = opened(&budget, 2).await;
    stream.await.unwrap();
    let error = rx.recv().await.unwrap().unwrap_err();
    assert_eq!(error.code(), tonic::Code::ResourceExhausted, "{error}");
    assert!(rx.recv().await.is_none());
}
