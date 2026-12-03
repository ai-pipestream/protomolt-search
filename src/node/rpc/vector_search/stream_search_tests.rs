//! Cancellation of the streaming vector scan without a race: what the pump
//! does with `Stop`, and a whole stream whose `Stop` is read while a one-slot
//! response leg holds the scan open.

use super::*;
use crate::pb::{FloorUpdate, StopStreamSearch, StreamEndReason, StreamSearchBatch};
use crate::vector::{VectorIndex, EMBEDDED_TURBOVEC};
use stream_search_request::Payload as Inbound;
use stream_search_response::Payload as Outbound;

type Frame = Result<StreamSearchRequest, Status>;

fn frame(payload: Inbound) -> Frame {
    Ok(StreamSearchRequest {
        payload: Some(payload),
    })
}

fn stop() -> Frame {
    frame(Inbound::Stop(StopStreamSearch {}))
}

fn raise(floor: f32) -> Frame {
    frame(Inbound::FloorUpdate(FloorUpdate { floor }))
}

#[tokio::test]
async fn stop_raises_the_cancel_flag_and_ends_the_pump() {
    let signals = Arc::new(StreamSignals::new(f32::NEG_INFINITY));
    let frames = tokio_stream::iter(vec![raise(0.5), raise(0.25), stop(), raise(9.0)]);
    let ready = Arc::new(AtomicBool::new(false));
    let answer = spawn_stream_pump(frames, Arc::clone(&signals), ready, false).await;
    assert!(matches!(answer, Ok(Ok(None))), "{answer:?}");
    assert!(signals.cancelled.load(AtomicOrdering::Acquire));
    let floor = f32::from_bits(signals.floor.load(AtomicOrdering::Acquire));
    assert_eq!(floor, 0.5, "only raises land, and none after Stop");
}

/// The engine's streaming emission chunk: the scan polls for `Stop` before
/// each chunk and sends each chunk's rows as one batch.
const CHUNK_ROWS: usize = 8192;
/// Chunks in the test shard. Over a one-slot response leg with only the
/// first batch taken, the second batch fills the slot and the third waits
/// on it, so the scan is at most three chunks in when `Stop` is read, and
/// stops at its next poll.
const CHUNKS: usize = 5;
const DIM: usize = 16;

/// A shard of `CHUNKS` emission chunks of arbitrary finite rows.
fn shard() -> NodeServiceImpl {
    let rows: Vec<f32> = (0..CHUNKS * CHUNK_ROWS * DIM)
        .map(|i| (i * 7919 % 2003) as f32 / 1001.0 - 1.0)
        .collect();
    let mut index = VectorIndex::create(EMBEDDED_TURBOVEC, DIM, 4).unwrap();
    index.add(&rows, DIM).unwrap();
    index.prepare().unwrap();
    NodeServiceImpl::new(Some(index), Default::default())
}

fn start() -> Frame {
    frame(Inbound::Start(StartStreamSearch {
        request_id: "held".into(),
        vector: vec![0.25; DIM],
        ..Default::default()
    }))
}

type ResponseLeg = mpsc::Receiver<Result<StreamSearchResponse, Status>>;

/// Read the response leg to its end and return its one summary with the
/// batches before it, having checked that nothing follows the summary.
async fn terminal(rx: &mut ResponseLeg) -> (StreamSearchSummary, Vec<StreamSearchBatch>) {
    let (mut summary, mut batches) = (None, Vec::new());
    while let Some(message) = rx.recv().await {
        assert!(summary.is_none(), "nothing follows the summary");
        match message.unwrap().payload {
            Some(Outbound::Summary(done)) => summary = Some(done),
            Some(Outbound::Batch(batch)) => batches.push(batch),
            other => panic!("unexpected stream message: {other:?}"),
        }
    }
    (summary.expect("terminal summary"), batches)
}

/// Bounds a wait that a correct handler ends at once, so a broken one fails
/// the test instead of hanging it.
const PUMP_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// The handler over a one-slot response leg, with its first batch taken.
async fn open_held_stream() -> (
    mpsc::Sender<Frame>,
    ResponseLeg,
    StreamSearchBatch,
    tokio::task::JoinHandle<()>,
) {
    let service = shard();
    let (leg, inbound) = mpsc::channel(2);
    let (tx, mut rx) = mpsc::channel(1);
    leg.send(start()).await.unwrap();
    let driver = service.stream_driver();
    let stream = tokio::spawn(drive_stream_search(
        ReceiverStream::new(inbound),
        tx,
        driver,
    ));
    let first = tokio::time::timeout(PUMP_WAIT, rx.recv()).await;
    let first = first.expect("the scan started").expect("first batch");
    let Some(Outbound::Batch(first)) = first.unwrap().payload else {
        panic!("the stream opens with a batch");
    };
    (leg, rx, first, stream)
}

fn records(batches: &[StreamSearchBatch]) -> u64 {
    batches.iter().map(|b| b.hits.len() as u64 / 12).sum()
}

/// Without `Stop` the same held stream runs to a complete summary.
#[tokio::test]
async fn an_unstopped_stream_certifies_the_whole_scan() {
    let (_leg, mut rx, first, stream) = open_held_stream().await;
    let rest = tokio::time::timeout(PUMP_WAIT, terminal(&mut rx)).await;
    let (done, later) = rest.expect("the scan ended");
    assert_eq!(later.len(), CHUNKS - 1);
    assert!(done.completed);
    assert_eq!(done.end_reason, StreamEndReason::Exhausted as i32);
    assert_eq!(done.blocks_scanned, CHUNKS as u64);
    assert_eq!(done.emitted, (CHUNKS * CHUNK_ROWS) as u64);
    assert_eq!(done.emitted, records(&[first]) + records(&later));
    stream.await.unwrap();
}

/// The whole handler, with `Stop` read while the scan is provably unfinished:
/// the flag the pump raises is the one the scan stops on and certifies against.
#[tokio::test]
async fn a_stop_read_during_the_scan_ends_in_an_incomplete_summary() {
    let (leg, mut rx, first, stream) = open_held_stream().await;
    leg.send(stop()).await.unwrap();
    // The pump lets go of the request leg only after it has raised the flag.
    tokio::time::timeout(PUMP_WAIT, leg.closed())
        .await
        .expect("the pump read Stop");

    let rest = tokio::time::timeout(PUMP_WAIT, terminal(&mut rx)).await;
    let (done, later) = rest.expect("the scan ended");
    assert!(
        later.len() <= 2,
        "the third batch held the scan open: {done:?}"
    );
    assert!(!done.completed);
    assert_eq!(done.end_reason, StreamEndReason::Abandoned as i32);
    assert_eq!(
        done.blocks_scanned,
        1 + later.len() as u64,
        "a batch per chunk"
    );
    assert_eq!(done.emitted, records(&[first]) + records(&later));
    stream.await.unwrap();
}
