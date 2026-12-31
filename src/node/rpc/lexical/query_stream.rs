//! Streaming BM25 query: candidate batches, floor exchange, and completion.

use crate::bm25_start::Bm25Start;
use crate::node::rpc::RequestLeg;
use crate::node::*;
use crate::read_to_end::ReadToEnd;
use std::future::Future;
use std::task::Poll;
use std::time::{Duration, Instant};
use tokio_stream::StreamExt;

#[cfg(test)]
#[path = "query_stream_tests.rs"]
mod tests;

type StreamTx = BacklogTx<Bm25QueryStreamResponse>;

/// Protocol: the first message must open the scan. A violation is answered
/// on `tx` and yields `None`.
async fn await_start(
    inbound: &mut impl RequestLeg<Bm25QueryStreamRequest>,
    tx: &StreamTx,
) -> Option<Bm25Start> {
    match inbound.next().await.transpose().and_then(Bm25Start::read) {
        Ok(start) => Some(start),
        Err(status) => {
            let _ = tx.finish(Err(status));
            None
        }
    }
}

/// Floor updates arrive on the same stream; this pump folds them into a
/// watch cell the blocking scan polls every few dozen steps. Updates are
/// monotone maxes, so only raises are stored — exactly the SearchShard pump.
/// `Stop` raises the cancel flag and ends the pump, so nothing after it counts.
/// The pump ends with the scan that reads its floors.
async fn pump_floors(
    mut inbound: impl RequestLeg<Bm25QueryStreamRequest>,
    floor_tx: watch::Sender<f32>,
    pump_cancelled: Arc<AtomicBool>,
) {
    loop {
        let message = tokio::select! {
            message = inbound.next() => message,
            () = floor_tx.closed() => break,
        };
        match message {
            Some(Ok(Bm25QueryStreamRequest {
                payload: Some(bm25_query_stream_request::Payload::FloorUpdate(u)),
            })) => {
                floor_tx.send_if_modified(|cur| {
                    if !u.floor.is_nan() && u.floor > *cur {
                        *cur = u.floor;
                        true
                    } else {
                        false
                    }
                });
            }
            Some(Ok(Bm25QueryStreamRequest {
                payload: Some(bm25_query_stream_request::Payload::Stop(_)),
            })) => {
                pump_cancelled.store(true, AtomicOrdering::Release);
                break;
            }
            // A second start or an empty payload: ignore.
            Some(Ok(_)) => {}
            // Client closed or the stream broke: stop pumping;
            // the scan finishes on its own either way.
            None | Some(Err(_)) => break,
        }
    }
}

/// How long a scan runs before it reports a raise of its own. The client has
/// to pass the raise on before any shard can prune by it, and each hop wakes a
/// process that may be scanning. A scan that ends within this time sends its
/// rows about as soon, and the client takes the same floor from them.
const FIRST_RAISE_AFTER: Duration = Duration::from_micros(500);

/// The scorer-side hook: publish strict raises of the running k-th best over
/// every floor known here (gated by the node's floor knobs), and hand back
/// the highest coordinator floor seen. The scan calls this every few dozen
/// rows, and it takes no lock unless the floor moved. A raise goes out when
/// nothing else waits on the response leg and the scan has run for
/// `first_raise_after`. One held back is not lost: it, or a higher one by
/// then, goes out at a later call.
fn floor_hook(
    service: &NodeServiceImpl,
    scan_tx: StreamTx,
    hook_cancelled: Arc<AtomicBool>,
    mut floor_rx: watch::Receiver<f32>,
    first_raise_after: Duration,
) -> impl FnMut(Option<f32>) -> Option<f32> {
    let begun = Instant::now();
    let share = service.knobs.share_floors();
    let floor_delta = service.knobs.floor_delta();
    let floor_min_interval_ms = service.knobs.floor_min_interval_ms();
    let min_interval =
        (floor_min_interval_ms > 0).then(|| Duration::from_millis(floor_min_interval_ms));
    let mut last_published = f32::NEG_INFINITY;
    let mut last_at: Option<Instant> = None;
    let mut shared = *floor_rx.borrow_and_update();
    let mut open = true;
    move |seed: Option<f32>| -> Option<f32> {
        if hook_cancelled.load(AtomicOrdering::Acquire) || scan_tx.is_closed() {
            hook_cancelled.store(true, AtomicOrdering::Release);
            return Some(f32::INFINITY);
        }
        if !share {
            return None;
        }
        if open {
            match floor_rx.has_changed() {
                Ok(false) => {}
                Ok(true) => shared = *floor_rx.borrow_and_update(),
                // The pump ended. What it stored last still counts.
                Err(_) => {
                    shared = *floor_rx.borrow();
                    open = false;
                }
            }
        }
        if let Some(seed) = seed {
            let debounced = matches!(
                (min_interval, last_at),
                (Some(interval), Some(at)) if at.elapsed() < interval
            );
            // The coordinator holds the shared floor already, so nothing at
            // or under it can raise anyone's.
            let raised = seed > shared && seed > last_published + floor_delta && !debounced;
            // Behind waiting rows a raise would only grow old. A later poll
            // sends it, because it does not count as published.
            if raised
                && (last_at.is_some() || begun.elapsed() >= first_raise_after)
                && scan_tx.offer(Bm25QueryStreamResponse {
                    payload: Some(bm25_query_stream_response::Payload::FloorUpdate(
                        FloorUpdate { floor: seed },
                    )),
                })
            {
                last_published = seed;
                last_at = Some(Instant::now());
            }
        }
        (shared != f32::NEG_INFINITY).then_some(shared)
    }
}

/// Bytes of one packed `(id, score)` record.
const RECORD: usize = 12;
/// The most records of one batch: 64 KiB amortizes framing, and stays below
/// tonic's default 4 MiB even if a caller lowers the process-wide cap.
const MOST_RECORDS: usize = 64 * 1024 / RECORD;
/// The fewest records gathered before the scan ends. Every batch wakes the
/// coordinator while the shards work, so for a top 100 smaller ones cost more
/// time than the floors they raise save.
const FEWEST_RECORDS: usize = 64;

/// Packs the scan's candidates and sends them on in batches.
struct CandidateBatches<'a> {
    tx: &'a StreamTx,
    cancelled: &'a AtomicBool,
    slot_offset: u64,
    /// Bytes of the first full batch, and of the next one after the shared
    /// floor rises.
    first: usize,
    /// Bytes of a full batch now.
    full: usize,
    /// The highest floor the search as a whole has reached.
    shared: f32,
    pending: Vec<u8>,
    /// Rows that score under this are in no answer.
    floor: f32,
    /// The records on their way to the client, or with it.
    emitted: u64,
}

impl<'a> CandidateBatches<'a> {
    /// The coordinator can raise a floor once it holds `k` rows, so a batch
    /// is a part of `k`: the first rows then count while the scan goes on.
    /// Rows sent early only pay when a higher shared floor comes back for them.
    /// From a shard far away none does before the scan ends, so each batch is
    /// twice the one before it until the shared floor rises.
    fn new(tx: &'a StreamTx, cancelled: &'a AtomicBool, slot_offset: u64, k: usize) -> Self {
        let first = RECORD * (k / 4).clamp(FEWEST_RECORDS, MOST_RECORDS);
        Self {
            tx,
            cancelled,
            slot_offset,
            first,
            full: first,
            shared: f32::NEG_INFINITY,
            pending: Vec::with_capacity(first),
            floor: f32::NEG_INFINITY,
            emitted: 0,
        }
    }

    /// Take out the pending rows that better ones have since left out.
    fn drop_ruled_out(&mut self) {
        let mut beside: Vec<()> = Vec::new();
        drop_rows_under(self.floor, RECORD, &mut self.pending, &mut beside);
    }

    /// Send what is pending. A stopped scan is never certified, so its
    /// rows are of no use to anyone.
    fn send(&mut self) {
        if self.pending.is_empty() || self.cancelled.load(AtomicOrdering::Acquire) {
            return;
        }
        let candidates = std::mem::replace(&mut self.pending, Vec::with_capacity(self.full));
        let records = (candidates.len() / RECORD) as u64;
        let batch = Bm25QueryStreamResponse {
            payload: Some(bm25_query_stream_response::Payload::CandidateBatch(
                Bm25CandidateBatch { candidates },
            )),
        };
        if self.tx.send(batch).is_ok() {
            self.emitted += records;
            self.trim();
        } else {
            self.cancelled.store(true, AtomicOrdering::Release);
        }
    }

    /// Take the records that better ones have since left out back out of what
    /// the client has not read.
    fn trim(&mut self) {
        let floor = self.floor;
        self.tx.trim(|message| {
            use bm25_query_stream_response::Payload::CandidateBatch;
            let Some(CandidateBatch(batch)) = &mut message.payload else {
                return true;
            };
            let mut beside: Vec<()> = Vec::new();
            self.emitted -= drop_rows_under(floor, RECORD, &mut batch.candidates, &mut beside);
            !batch.candidates.is_empty()
        });
    }
}

impl bm25::CandidateSink for CandidateBatches<'_> {
    fn offer(&mut self, doc: u32, score: f32) {
        let id = self.slot_offset + u64::from(doc);
        self.pending.extend_from_slice(&id.to_le_bytes());
        self.pending.extend_from_slice(&score.to_le_bytes());
        if self.pending.len() >= self.full {
            self.drop_ruled_out();
            // Under half, there is room for as many more before the next look.
            if self.pending.len() * 2 > self.full {
                self.full = (self.full * 2).min(RECORD * MOST_RECORDS);
                self.send();
            }
        }
    }

    fn rule_out(&mut self, floor: f32) {
        self.floor = self.floor.max(floor);
    }

    fn reached(&mut self, floor: f32) {
        self.rule_out(floor);
        if floor > self.shared {
            self.shared = floor;
            self.full = self.first;
        }
    }

    fn finish(&mut self) {
        self.drop_ruled_out();
        self.send();
    }
}

/// Run the scan on this thread of the blocking pool, streaming its candidates.
/// Returns the scan's response, whether it ran to completion, and the records
/// the client is sent.
fn scan_candidates(
    service: &NodeServiceImpl,
    start: Bm25Start,
    tx: &StreamTx,
    cancelled: &Arc<AtomicBool>,
    floor_rx: watch::Receiver<f32>,
) -> (Result<Bm25QueryResponse, Status>, bool, u64) {
    let flag = Arc::clone(cancelled);
    let mut hook = floor_hook(service, tx.clone(), flag, floor_rx, FIRST_RAISE_AFTER);
    let offset = service.config.slot_offset;
    let named_any = !start.query().left_out.is_empty();
    let mut batches = CandidateBatches::new(tx, cancelled, offset, start.query().k as usize);
    let response = service.run_bm25_start(start, Some(&mut hook), Some(&mut batches));
    let emitted = batches.emitted;
    let completed = !cancelled.load(AtomicOrdering::Acquire);
    let heeded = |response| Bm25QueryResponse {
        left_out_heeded: named_any,
        ..response
    };
    (response.map(heeded), completed, emitted)
}

/// Run the scan on the blocking pool, once there is room for the answer that
/// its client may leave unread, and send its terminal certificate. The scan
/// certifies completion, and its response rides along, only when it finds
/// `cancelled` clear after its last candidate is sent. The pump sets that
/// flag concurrently, so a `Stop` the pump reads later changes nothing.
/// `scanning` is set once the scan waits for nothing its client has to do.
async fn scan_and_certify(
    service: NodeServiceImpl,
    start: Bm25Start,
    tx: StreamTx,
    cancelled: Arc<AtomicBool>,
    floor_rx: watch::Receiver<f32>,
    scanning: &AtomicBool,
) {
    let scoring_fingerprint = bm25_scoring_fingerprint(&start);
    let unread = u64::from(start.query().k) * RECORD as u64;
    let Ok(room) = tx.make_room(unread).await else {
        return;
    };
    scanning.store(true, AtomicOrdering::Release);
    let candidate_tx = tx.clone();
    let outcome = tokio::task::spawn_blocking(move || {
        let _room = room;
        scan_candidates(&service, start, &candidate_tx, &cancelled, floor_rx)
    })
    .await
    .unwrap_or_else(|e| {
        (
            Err(Status::internal(format!("bm25 stream task failed: {e}"))),
            false,
            0,
        )
    });
    let _ = match outcome {
        (Ok(response), completed, candidates_emitted) => tx.finish(Ok(Bm25QueryStreamResponse {
            payload: Some(bm25_query_stream_response::Payload::Completion(
                Bm25StreamCompletion {
                    status: crate::query_status::scan_status(completed) as i32,
                    response: completed.then_some(response),
                    scoring_fingerprint,
                    candidates_emitted,
                    ..Default::default()
                },
            )),
        })),
        (Err(e), _, _) => tx.finish(Err(e)),
    };
}

async fn run_query_stream(
    service: NodeServiceImpl,
    mut inbound: impl RequestLeg<Bm25QueryStreamRequest> + Send + 'static,
    tx: StreamTx,
    scanning: Arc<AtomicBool>,
) {
    let Some(start) = await_start(&mut inbound, &tx).await else {
        return;
    };
    let (floor_tx, floor_rx) = watch::channel(f32::NEG_INFINITY);
    let cancelled = Arc::new(AtomicBool::new(false));
    let pump = pump_floors(inbound, floor_tx, Arc::clone(&cancelled));
    // The scan is polled first, so it is under way before anything else is.
    tokio::join!(
        scan_and_certify(service, start, tx.clone(), cancelled, floor_rx, &scanning),
        pump
    );
    // The client may still have most of the answer to read.
    let _ = tx.read_out().await;
}

impl NodeServiceImpl {
    pub(in crate::node::rpc) async fn handle_bm25_query_stream(
        &self,
        request: Request<Streaming<Bm25QueryStreamRequest>>,
    ) -> Result<Response<<Self as NodeService>::Bm25QueryStreamStream>, Status> {
        crate::metrics::timed_stream(Route::Bm25QueryStream, request, |request| async move {
            let inbound = ReadToEnd::new(request);
            let (tx, mut rx) = backlog(&self.config.stream_backlog);
            let scanning = Arc::new(AtomicBool::new(false));
            // The start message mostly comes right behind the call, so the scan
            // can begin here, without another task to wake.
            let mut run = Box::pin(run_query_stream(
                self.clone(),
                inbound,
                tx,
                Arc::clone(&scanning),
            ));
            let begun = std::future::poll_fn(|cx| Poll::Ready(run.as_mut().poll(cx))).await;
            if begun.is_pending() {
                tokio::spawn(run);
            }
            // A scan under way answers by itself, so the response opens with
            // its first message and the client wakes once for both. A client
            // whose start is still to come may wait for the response before
            // it sends that, and one that keeps the scan waiting for room may
            // have to read another stream first: theirs opens at once.
            if scanning.load(AtomicOrdering::Acquire) {
                rx.ready().await;
            }
            Ok(Response::new(rx))
        })
        .await
    }
}
