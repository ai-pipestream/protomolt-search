//! Streaming BM25 query: candidate batches, floor exchange, and completion.

use crate::node::rpc::RequestLeg;
use crate::node::*;
use crate::read_to_end::ReadToEnd;
use std::future::Future;
use std::task::Poll;
use tokio_stream::StreamExt;

#[cfg(test)]
#[path = "query_stream_tests.rs"]
mod tests;

type StreamTx = mpsc::Sender<Result<Bm25QueryStreamResponse, Status>>;

/// Protocol: the first message must be Start. A violation is answered on
/// `tx` and yields `None`.
async fn await_start(
    inbound: &mut impl RequestLeg<Bm25QueryStreamRequest>,
    tx: &StreamTx,
) -> Option<Bm25QueryRequest> {
    match inbound.next().await {
        Some(Ok(Bm25QueryStreamRequest {
            payload: Some(bm25_query_stream_request::Payload::Start(req)),
        })) => Some(req),
        Some(Ok(_)) | None => {
            let _ = tx
                .send(Err(Status::invalid_argument(
                    "first Bm25QueryStreamRequest must be a Bm25QueryRequest start",
                )))
                .await;
            None
        }
        Some(Err(e)) => {
            let _ = tx.send(Err(e)).await;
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
            // Duplicate Start or empty payload: ignore.
            Some(Ok(_)) => {}
            // Client closed or the stream broke: stop pumping;
            // the scan finishes on its own either way.
            None | Some(Err(_)) => break,
        }
    }
}

/// The scorer-side hook: publish strict raises of the running k-th best over
/// every floor known here (gated by the node's floor knobs), and hand back
/// the highest coordinator floor seen. The scan calls this every few dozen
/// rows, and it takes no lock unless the floor moved. A raise goes out when
/// nothing else waits on the response leg. One that finds something waiting
/// is not lost: it, or a higher one by then, goes out at a later call.
fn floor_hook(
    service: &NodeServiceImpl,
    scan_tx: StreamTx,
    hook_cancelled: Arc<AtomicBool>,
    mut floor_rx: watch::Receiver<f32>,
) -> impl FnMut(Option<f32>) -> Option<f32> {
    let share = service.knobs.share_floors();
    let floor_delta = service.knobs.floor_delta();
    let floor_min_interval_ms = service.knobs.floor_min_interval_ms();
    let min_interval = (floor_min_interval_ms > 0)
        .then(|| std::time::Duration::from_millis(floor_min_interval_ms));
    let mut last_published = f32::NEG_INFINITY;
    let mut last_at: Option<std::time::Instant> = None;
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
            if raised && scan_tx.capacity() == scan_tx.max_capacity() {
                let update = scan_tx.try_send(Ok(Bm25QueryStreamResponse {
                    payload: Some(bm25_query_stream_response::Payload::FloorUpdate(
                        FloorUpdate { floor: seed },
                    )),
                }));
                if update.is_ok() {
                    last_published = seed;
                    last_at = Some(std::time::Instant::now());
                }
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
    /// The records the client accepted.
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
        let mut kept = 0;
        for at in (0..self.pending.len()).step_by(RECORD) {
            let score = &self.pending[at + 8..at + RECORD];
            if f32::from_le_bytes(score.try_into().expect("4-byte score")) >= self.floor {
                self.pending.copy_within(at..at + RECORD, kept);
                kept += RECORD;
            }
        }
        self.pending.truncate(kept);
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
        if self.tx.blocking_send(Ok(batch)).is_ok() {
            self.emitted += records;
        } else {
            self.cancelled.store(true, AtomicOrdering::Release);
        }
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

/// Run the scan on the blocking pool, streaming its candidates. Returns the
/// scan's response, whether it ran to completion, and the records the client
/// accepted.
fn scan_candidates(
    service: &NodeServiceImpl,
    req: Bm25QueryRequest,
    mut hook: impl FnMut(Option<f32>) -> Option<f32>,
    candidate_tx: &StreamTx,
    scan_cancelled: &AtomicBool,
) -> (Result<Bm25QueryResponse, Status>, bool, u64) {
    let offset = service.config.slot_offset;
    let mut batches = CandidateBatches::new(candidate_tx, scan_cancelled, offset, req.k as usize);
    let response = service.run_bm25_query_live(req, Some(&mut hook), Some(&mut batches));
    let emitted = batches.emitted;
    let completed = !scan_cancelled.load(AtomicOrdering::Acquire);
    (response, completed, emitted)
}

/// Run the scan on the blocking pool and send its terminal certificate. The
/// scan certifies completion, and its response rides along, only when it
/// finds `cancelled` clear after its last candidate is sent. The pump sets
/// that flag concurrently, so a `Stop` the pump reads later changes nothing.
async fn scan_and_certify(
    service: NodeServiceImpl,
    req: Bm25QueryRequest,
    tx: StreamTx,
    cancelled: Arc<AtomicBool>,
    floor_rx: watch::Receiver<f32>,
) {
    let hook = floor_hook(&service, tx.clone(), Arc::clone(&cancelled), floor_rx);
    let scoring_fingerprint = bm25_scoring_fingerprint(&req);
    let candidate_tx = tx.clone();
    let outcome = tokio::task::spawn_blocking(move || {
        scan_candidates(&service, req, hook, &candidate_tx, &cancelled)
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
        (Ok(response), completed, candidates_emitted) => {
            tx.send(Ok(Bm25QueryStreamResponse {
                payload: Some(bm25_query_stream_response::Payload::Completion(
                    Bm25StreamCompletion {
                        status: crate::query_status::scan_status(completed) as i32,
                        response: completed.then_some(response),
                        scoring_fingerprint,
                        candidates_emitted,
                    },
                )),
            }))
            .await
        }
        (Err(e), _, _) => tx.send(Err(e)).await,
    };
}

async fn run_query_stream(
    service: NodeServiceImpl,
    mut inbound: impl RequestLeg<Bm25QueryStreamRequest> + Send + 'static,
    tx: StreamTx,
) {
    let Some(req) = await_start(&mut inbound, &tx).await else {
        return;
    };
    let (floor_tx, floor_rx) = watch::channel(f32::NEG_INFINITY);
    let cancelled = Arc::new(AtomicBool::new(false));
    let pump = pump_floors(inbound, floor_tx, Arc::clone(&cancelled));
    // The scan is polled first, so it is under way before anything else is.
    tokio::join!(
        scan_and_certify(service, req, tx, cancelled, floor_rx),
        pump
    );
}

impl NodeServiceImpl {
    pub(in crate::node::rpc) async fn handle_bm25_query_stream(
        &self,
        request: Request<Streaming<Bm25QueryStreamRequest>>,
    ) -> Result<Response<<Self as NodeService>::Bm25QueryStreamStream>, Status> {
        crate::metrics::timed_stream(Route::Bm25QueryStream, request, |request| async move {
            let inbound = ReadToEnd::new(request);
            let (tx, rx) = mpsc::channel::<Result<Bm25QueryStreamResponse, Status>>(64);
            // The start message mostly comes right behind the call, so the scan
            // can begin here, without another task to wake.
            let mut run = Box::pin(run_query_stream(self.clone(), inbound, tx));
            let begun = std::future::poll_fn(|cx| Poll::Ready(run.as_mut().poll(cx))).await;
            if begun.is_pending() {
                tokio::spawn(run);
            }
            Ok(Response::new(ReceiverStream::new(rx)))
        })
        .await
    }
}
