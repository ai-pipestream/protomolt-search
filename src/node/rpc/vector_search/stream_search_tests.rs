//! Cancellation of the streaming vector scan without a race: what the pump
//! does with `Stop`, and whole streams, quantized and exact FP32, whose `Stop`
//! is read while the response leg holds the scan open.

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
    let (bar, _) = BarSlot::of(&StartStreamSearch::default());
    let answer = spawn_stream_pump(frames, Arc::clone(&signals), ready, false, bar).await;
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
/// sends each chunk's rows as one batch. Over a response leg that holds the
/// scan while one message is unread, with only the first batch taken, the
/// second batch waits in the leg and the third is held, so a scan is at most
/// three chunks in when `Stop` is read, and stops at its next poll.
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
fn shard() -> NodeServiceImpl {
    let rows: Vec<f32> = (0..ROWS * DIM)
        .map(|i| (i * 7919 % 2003) as f32 / 1001.0 - 1.0)
        .collect();
    let mut index = VectorIndex::create(EMBEDDED_TURBOVEC, DIM, 4).unwrap();
    index.add(&rows, DIM).unwrap();
    index.prepare().unwrap();
    let exact = ExactVectorStore::from_values(DIM, rows).unwrap();
    NodeServiceImpl::new(
        Some(index),
        crate::harness::stated_embedding(crate::harness::TEST_MODEL, DIM),
    )
    .with_exact_vectors(Some(exact))
    .unwrap()
}

fn start(scan: Scan) -> Frame {
    start_keeping(scan, None)
}

fn start_keeping(scan: Scan, keep_rows: Option<u32>) -> Frame {
    frame(Inbound::Start(StartStreamSearch {
        vector_field: "vector".into(),
        embedding_model: crate::harness::TEST_MODEL.into(),
        request_id: "held".into(),
        vector: vec![0.25; DIM],
        exact_fp32_scan: matches!(scan, Scan::ExactFp32),
        keep_rows,
        ..Default::default()
    }))
}

type ResponseLeg = BacklogRx<StreamSearchResponse>;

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

/// The handler over a leg that holds the scan while one message is unread,
/// with its first batch taken.
async fn open_held_stream(
    scan: Scan,
) -> (
    mpsc::Sender<Frame>,
    ResponseLeg,
    StreamSearchBatch,
    tokio::task::JoinHandle<()>,
) {
    let service = shard();
    let (leg, inbound) = mpsc::channel(2);
    let (tx, mut rx) = held_backlog(1);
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
    for scan in Scan::BOTH {
        let (_leg, mut rx, first, stream) = open_held_stream(scan).await;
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
    for scan in Scan::BOTH {
        let (leg, mut rx, first, stream) = open_held_stream(scan).await;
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

/// The time limit of the identity exchange does not run while the client
/// still reads the rows of a scan that ended long before.
#[tokio::test]
async fn the_time_for_identities_begins_when_the_client_has_read_the_rows() {
    const LIMIT_MS: u32 = 1000;
    for scan in Scan::BOTH {
        let Ok(StreamSearchRequest {
            payload: Some(Inbound::Start(mut opening)),
        }) = start(scan)
        else {
            unreachable!("a start message");
        };
        opening.identity_limits = Some(StreamIdentityLimits {
            max_rows: 1,
            max_response_bytes: 1 << 20,
            timeout_ms: LIMIT_MS,
        });
        let (leg, inbound) = mpsc::channel(2);
        let (tx, mut rx) = backlog(&StreamBacklog::default());
        leg.send(frame(Inbound::Start(opening))).await.unwrap();
        let driver = shard().stream_driver();
        let stream = tokio::spawn(drive_stream_search(
            ReceiverStream::new(inbound),
            tx,
            driver,
        ));
        let pause = std::time::Duration::from_millis(u64::from(LIMIT_MS) * 3 / 2);
        for chunk in 0..scan.chunks() {
            let batch = rx.recv().await.expect("a batch a chunk").unwrap();
            assert!(matches!(batch.payload, Some(Outbound::Batch(_))));
            if chunk == 0 {
                tokio::time::sleep(pause).await;
            }
        }
        let ready = rx.recv().await.expect("the exchange begins");
        let ready = ready.unwrap_or_else(|error| panic!("{scan:?}: {error}"));
        assert!(matches!(ready.payload, Some(Outbound::IdentityReady(_))));
        let wanted = crate::pb::ResolveStreamIdentities {
            vector_ids: vec![7],
        };
        leg.send(frame(Inbound::ResolveIdentities(wanted)))
            .await
            .unwrap();
        let answer = rx.recv().await.expect("the identities").unwrap();
        assert!(matches!(answer.payload, Some(Outbound::Identities(_))));
        let (done, later) = terminal(&mut rx).await;
        assert!(later.is_empty());
        assert_eq!(done.status, QueryStatus::Success as i32, "{scan:?}");
        stream.await.unwrap();
    }
}

/// One whole stream with no word from the coordinator: its summary, and the
/// rows it sent as (row, score bits), best first.
async fn whole_stream(
    scan: Scan,
    keep_rows: Option<u32>,
) -> (StreamSearchSummary, Vec<(u64, f32)>) {
    let (leg, inbound) = mpsc::channel(1);
    let (tx, mut rx) = backlog(&StreamBacklog::default());
    leg.send(start_keeping(scan, keep_rows)).await.unwrap();
    let stream = tokio::spawn(drive_stream_search(
        ReceiverStream::new(inbound),
        tx,
        shard().stream_driver(),
    ));
    let read = tokio::time::timeout(HANDLER_WAIT, terminal(&mut rx)).await;
    let (done, batches) = read.expect("the scan ended");
    stream.await.unwrap();
    assert_eq!(done.emitted, records(&batches), "{scan:?}");
    let hits = batches.iter().flat_map(|b| b.hits.as_chunks::<STRIDE>().0);
    let mut rows: Vec<(u64, f32)> = hits
        .map(|hit| {
            let (row, score) = hit.split_at(8);
            let row = u64::from_le_bytes(row.try_into().unwrap());
            (row, f32::from_le_bytes(score.try_into().unwrap()))
        })
        .collect();
    rows.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    (done, rows)
}

/// A shard that is told how many rows the caller keeps sends its best that
/// many, every row that ties the last of them, and few others.
#[tokio::test]
async fn a_stream_leaves_out_the_rows_under_its_own_best() {
    for scan in Scan::BOTH {
        let (_, all) = whole_stream(scan, None).await;
        assert_eq!(all.len(), ROWS, "{scan:?}: no number, every row");
        for keep in [1, 10, 1_000] {
            let (done, sent) = whole_stream(scan, Some(keep as u32)).await;
            let last = all[keep - 1].1;
            let due = all.partition_point(|&(_, score)| score >= last);
            assert_eq!(sent[..due], all[..due], "{scan:?}: keep {keep}");
            assert_eq!(done.status, QueryStatus::Success as i32, "{scan:?}");
            assert_eq!(done.blocks_scanned, scan.chunks() as u64, "{scan:?}");
            // Each chunk may send its own best rows, with their ties.
            assert!(
                sent.len() < ROWS / 4,
                "{scan:?}: keep {keep}: {}",
                sent.len()
            );
        }
        let (_, sent) = whole_stream(scan, Some(ROWS as u32 + 1)).await;
        assert_eq!(sent, all, "{scan:?}: more than the shard holds");
    }
}

/// A stream of every row starts once there is room for them, or for half of
/// what the budget allows, and then sends them all. It keeps no lane while it
/// waits.
#[tokio::test(start_paused = true)]
async fn a_stream_of_every_row_waits_for_room_and_is_answered() {
    for scan in Scan::BOTH {
        let budget = StreamBacklog::new(2 * STARTS_AT_ONCE);
        let (other, _rx) = backlog::<StreamSearchResponse>(&budget);
        let room = other.make_room(u64::MAX).await.unwrap();
        let (more, _rx) = backlog::<StreamSearchResponse>(&budget);
        let _room = more.make_room(u64::MAX).await.unwrap();
        let mut service = shard();
        let lanes = ExactLanes::new(1);
        service.exact_lanes = lanes.clone();
        let (leg, inbound) = mpsc::channel(1);
        leg.send(start(scan)).await.unwrap();
        let (tx, mut rx) = backlog(&budget);
        let stream = tokio::spawn(drive_stream_search(
            ReceiverStream::new(inbound),
            tx,
            service.stream_driver(),
        ));
        let early = tokio::time::timeout(HANDLER_WAIT, rx.recv()).await;
        assert!(early.is_err(), "{scan:?}: there is no room yet: {early:?}");
        let lane = tokio::time::timeout(HANDLER_WAIT, lanes.hold()).await;
        drop(lane.unwrap_or_else(|_| panic!("{scan:?}: waits for room with a lane")));
        drop(room);
        let (done, batches) = terminal(&mut rx).await;
        assert_eq!(records(&batches), ROWS as u64, "{scan:?}");
        assert_eq!(done.status, QueryStatus::Success as i32, "{scan:?}");
        stream.await.unwrap();
    }
}

/// An answer has no more rows than the shard, however many the caller keeps,
/// and the scan waits for no more room than that.
#[tokio::test]
async fn a_scan_that_keeps_more_rows_than_there_are_asks_for_room_for_those() {
    let shard_bytes = (ROWS * STRIDE) as u64;
    for scan in Scan::BOTH {
        let budget = StreamBacklog::new(4 * shard_bytes);
        let (other, _rx) = backlog::<StreamSearchResponse>(&budget);
        let _half = other.make_room(u64::MAX).await.unwrap();
        let (more, _rx) = backlog::<StreamSearchResponse>(&budget);
        let _quarter = more.make_room(shard_bytes).await.unwrap();
        let (leg, inbound) = mpsc::channel(1);
        let keep = Some(100 * ROWS as u32);
        leg.send(start_keeping(scan, keep)).await.unwrap();
        let (tx, mut rx) = backlog(&budget);
        let stream = tokio::spawn(drive_stream_search(
            ReceiverStream::new(inbound),
            tx,
            shard().stream_driver(),
        ));
        let answer = tokio::time::timeout(HANDLER_WAIT, terminal(&mut rx)).await;
        let (_, batches) = answer.unwrap_or_else(|_| panic!("{scan:?} waits for room"));
        assert_eq!(records(&batches), ROWS as u64, "{scan:?}");
        stream.await.unwrap();
    }
}
