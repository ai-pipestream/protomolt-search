//! Cancellation of the streaming vector scan without a race: what the pump
//! does with `Stop`, and whole streams, quantized and exact FP32, whose `Stop`
//! is read while a one-slot response leg holds the scan open.

use super::super::exact_scan::EXACT_SCAN_CHUNK_ROWS;
use super::*;
use crate::exact_vectors::ExactVectorStore;
use crate::pb::{FloorUpdate, QueryStatus, StopStreamSearch, StreamEndReason, StreamSearchBatch};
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

/// The quantized engine's streaming emission chunk.
const CHUNK_ROWS: usize = 8192;
/// Rows in the test shard: five quantized chunks, ten exact ones.
const ROWS: usize = 5 * CHUNK_ROWS;
const DIM: usize = 16;
/// Bytes per record in a batch without parent ids.
const STRIDE: usize = 12;

/// The two scans a stream runs. Each polls for `Stop` before every chunk and
/// sends each chunk's rows as one batch. Over a one-slot response leg with
/// only the first batch taken, the second batch fills the slot and the third
/// waits on it, so a scan is at most three chunks in when `Stop` is read, and
/// stops at its next poll.
#[derive(Clone, Copy, Debug)]
enum Scan {
    Quantized,
    ExactFp32,
}

impl Scan {
    const BOTH: [Scan; 2] = [Scan::Quantized, Scan::ExactFp32];

    fn chunks(self) -> usize {
        match self {
            Scan::Quantized => ROWS / CHUNK_ROWS,
            Scan::ExactFp32 => ROWS / EXACT_SCAN_CHUNK_ROWS,
        }
    }
}

/// A shard of `ROWS` arbitrary finite rows with their FP32 sidecar.
fn shard(config: NodeConfig) -> NodeServiceImpl {
    let rows: Vec<f32> = (0..ROWS * DIM)
        .map(|i| (i * 7919 % 2003) as f32 / 1001.0 - 1.0)
        .collect();
    let mut index = VectorIndex::create(EMBEDDED_TURBOVEC, DIM, 4).unwrap();
    index.add(&rows, DIM).unwrap();
    index.prepare().unwrap();
    let exact = ExactVectorStore::from_values(DIM, rows).unwrap();
    NodeServiceImpl::new(Some(index), config)
        .with_exact_vectors(Some(exact))
        .unwrap()
}

fn start(scan: Scan) -> Frame {
    frame(Inbound::Start(StartStreamSearch {
        vector_field: "vector".into(),
        embedding_model: crate::harness::TEST_MODEL.into(),
        request_id: "held".into(),
        vector: vec![0.25; DIM],
        exact_fp32_scan: matches!(scan, Scan::ExactFp32),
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

/// Bounds each wait in these tests, all of which a correct handler ends at
/// once, so a broken one fails the test instead of hanging it.
const HANDLER_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// The handler over a one-slot response leg, with its first batch taken.
async fn open_held_stream(
    service: &NodeServiceImpl,
    scan: Scan,
) -> (
    mpsc::Sender<Frame>,
    ResponseLeg,
    StreamSearchBatch,
    tokio::task::JoinHandle<()>,
) {
    let (leg, inbound) = mpsc::channel(2);
    let (tx, mut rx) = mpsc::channel(1);
    leg.send(start(scan)).await.unwrap();
    let driver = service.stream_driver();
    let stream = tokio::spawn(drive_stream_search(
        ReceiverStream::new(inbound),
        tx,
        driver,
    ));
    let first = tokio::time::timeout(HANDLER_WAIT, rx.recv()).await;
    let first = first.expect("the scan started").expect("first batch");
    let Some(Outbound::Batch(first)) = first.unwrap().payload else {
        panic!("{scan:?}: the stream opens with a batch");
    };
    (leg, rx, first, stream)
}

fn records(batches: &[StreamSearchBatch]) -> u64 {
    let whole = |b: &StreamSearchBatch| b.hits.len().is_multiple_of(STRIDE);
    assert!(batches.iter().all(whole), "whole records only");
    batches.iter().map(|b| (b.hits.len() / STRIDE) as u64).sum()
}

/// Without `Stop` the same held stream runs to a complete summary.
#[tokio::test]
async fn an_unstopped_stream_certifies_the_whole_scan() {
    let service = shard(crate::harness::stated_embedding(
        crate::harness::TEST_MODEL,
        DIM,
    ));
    for scan in Scan::BOTH {
        let (_leg, mut rx, first, stream) = open_held_stream(&service, scan).await;
        let rest = tokio::time::timeout(HANDLER_WAIT, terminal(&mut rx)).await;
        let (done, later) = rest.expect("the scan ended");
        assert_eq!(later.len(), scan.chunks() - 1, "{scan:?}");
        assert_eq!(done.status, QueryStatus::Success as i32, "{scan:?}");
        assert_eq!(
            done.end_reason,
            StreamEndReason::Exhausted as i32,
            "{scan:?}"
        );
        assert_eq!(done.blocks_scanned, scan.chunks() as u64, "{scan:?}");
        assert_eq!(done.emitted, ROWS as u64, "{scan:?}");
        let sent = records(&[first]) + records(&later);
        assert_eq!(done.emitted, sent, "{scan:?}");
        stream.await.unwrap();
    }
}

/// The whole handler, with `Stop` read while the scan is provably unfinished:
/// the flag the pump raises is the one the scan stops on and certifies against.
#[tokio::test]
async fn a_stop_read_during_the_scan_ends_in_an_incomplete_summary() {
    let service = shard(crate::harness::stated_embedding(
        crate::harness::TEST_MODEL,
        DIM,
    ));
    for scan in Scan::BOTH {
        let (leg, mut rx, first, stream) = open_held_stream(&service, scan).await;
        leg.send(stop()).await.unwrap();
        // The pump lets go of the request leg only after it has raised the flag.
        tokio::time::timeout(HANDLER_WAIT, leg.closed())
            .await
            .expect("the pump read Stop");

        let rest = tokio::time::timeout(HANDLER_WAIT, terminal(&mut rx)).await;
        let (done, later) = rest.expect("the scan ended");
        assert!(
            later.len() <= 2,
            "{scan:?}: Stop did not end the held scan: {done:?}"
        );
        assert_eq!(done.status, QueryStatus::Warn as i32, "{scan:?}");
        assert_eq!(
            done.end_reason,
            StreamEndReason::Abandoned as i32,
            "{scan:?}"
        );
        let chunks = 1 + later.len() as u64;
        assert_eq!(done.blocks_scanned, chunks, "{scan:?}: a batch per chunk");
        let sent = records(&[first]) + records(&later);
        assert_eq!(done.emitted, sent, "{scan:?}");
        stream.await.unwrap();
    }
}

/// A scan whose reader has stopped reading keeps one lane, so other exact
/// scans of the shard still run.
#[tokio::test]
async fn an_exact_scan_held_by_its_reader_does_not_hold_up_another() {
    let service = shard(NodeConfig {
        rerank_parallel: 2,
        ..crate::harness::stated_embedding(crate::harness::TEST_MODEL, DIM)
    });
    let (_leg, _unread, _first, held) = open_held_stream(&service, Scan::ExactFp32).await;
    let (_other_leg, mut rx, first, other) = open_held_stream(&service, Scan::ExactFp32).await;
    let rest = tokio::time::timeout(HANDLER_WAIT, terminal(&mut rx)).await;
    let (done, later) = rest.expect("the second scan ran beside the held one");
    assert_eq!(records(&[first]) + records(&later), done.emitted);
    assert_eq!(done.emitted, ROWS as u64);
    other.await.unwrap();
    assert!(
        !held.is_finished(),
        "the first scan still waits for its reader"
    );
}
