//! Streaming `StreamSearch` RPC coordination, request pumping, and identity resolution.

use crate::node::rpc::RequestLeg;
use crate::node::*;
use crate::pb::{StartStreamSearch, StreamIdentityLimits};
use crate::read_to_end::ReadToEnd;
use tokio_stream::StreamExt;

use super::exact_stream::run_exact_fp32_stream_scan;
use super::stream_scan::{
    run_stream_scan_blocking, StreamScanCtx, StreamScanResult, StreamScanned,
};
use super::stream_widen::{check_widen_offer, widen_together, BarSlot, PausedWalks};
use super::validate_scan_filters;

#[cfg(test)]
#[path = "stream_widen_tests.rs"]
mod widen_tests;

#[cfg(test)]
#[path = "stream_search_tests.rs"]
mod tests;

fn spawn_stream_pump(
    mut inbound: impl RequestLeg<StreamSearchRequest> + Send + 'static,
    pump_signals: Arc<StreamSignals>,
    pump_ready: Arc<AtomicBool>,
    identity_enabled: bool,
    mut bar: BarSlot,
) -> tokio::task::JoinHandle<Result<Option<crate::pb::ResolveStreamIdentities>, Status>> {
    tokio::spawn(async move {
        loop {
            match inbound.next().await {
                Some(Ok(StreamSearchRequest {
                    payload: Some(stream_search_request::Payload::FloorUpdate(u)),
                })) => raise_floor_cell(&pump_signals.floor, u.floor),
                Some(Ok(StreamSearchRequest {
                    payload: Some(stream_search_request::Payload::Stop(_)),
                })) => {
                    pump_signals.cancelled.store(true, AtomicOrdering::Release);
                    return Ok(None);
                }
                Some(Ok(StreamSearchRequest {
                    payload: Some(stream_search_request::Payload::ResolveIdentities(selection)),
                })) => {
                    if !identity_enabled || !pump_ready.load(AtomicOrdering::Acquire) {
                        pump_signals.cancelled.store(true, AtomicOrdering::Release);
                        return Err(Status::failed_precondition(
                            "ResolveStreamIdentities requires this stream's IdentityReady",
                        ));
                    }
                    return Ok(Some(selection));
                }
                Some(Ok(StreamSearchRequest {
                    payload: Some(stream_search_request::Payload::WidenBar(told)),
                })) => {
                    if let Err(refused) = bar.put(told) {
                        pump_signals.cancelled.store(true, AtomicOrdering::Release);
                        return Err(refused);
                    }
                }
                Some(Ok(_)) => {}
                None | Some(Err(_)) => {
                    if identity_enabled {
                        pump_signals.cancelled.store(true, AtomicOrdering::Release);
                        return Err(Status::cancelled("identity request stream closed"));
                    }
                    return Ok(None);
                }
            }
        }
    })
}

struct IdentityExchangeCtx {
    limits: StreamIdentityLimits,
    deadline: std::time::Instant,
    identities: crate::query_identity::ScanIdentities,
}

async fn run_identity_step(
    tx: &mpsc::Sender<Result<StreamSearchResponse, Status>>,
    pump: &mut tokio::task::JoinHandle<Result<Option<crate::pb::ResolveStreamIdentities>, Status>>,
    signals: &Arc<StreamSignals>,
    identity_ready: &AtomicBool,
    ctx: IdentityExchangeCtx,
    summary: &mut StreamSearchSummary,
) -> Result<(), Status> {
    if !summary.certified() {
        if pump.is_finished() {
            pump.await
                .map_err(|e| Status::internal(format!("identity request task failed: {e}")))??;
        }
        return Ok(());
    }
    identity_ready.store(true, AtomicOrdering::Release);
    tx.send(Ok(StreamSearchResponse {
        payload: Some(stream_search_response::Payload::IdentityReady(
            crate::pb::StreamIdentityReady {
                scan: Some(summary.clone()),
                range: ctx.identities.range(),
            },
        )),
    }))
    .await
    .map_err(|_| Status::cancelled("identity response stream closed"))?;
    let selection = pump
        .await
        .map_err(|e| Status::internal(format!("identity request task failed: {e}")))??;
    match selection {
        Some(selection) => {
            let limits = ctx.limits;
            let deadline = ctx.deadline;
            let identities = ctx.identities;
            let cancelled = Arc::clone(signals);
            let response = tokio::task::spawn_blocking(move || {
                identities.resolve_until(selection, &limits, deadline, &cancelled.cancelled)
            })
            .await
            .map_err(|e| Status::internal(format!("identity selection task failed: {e}")))??;
            tx.send(Ok(response))
                .await
                .map_err(|_| Status::cancelled("identity response stream closed"))?;
        }
        None => {
            summary.status = crate::pb::QueryStatus::Warn as i32;
            summary.end_reason = crate::pb::StreamEndReason::Abandoned as i32;
        }
    }
    Ok(())
}

async fn read_validated_stream_start(
    inbound: &mut impl RequestLeg<StreamSearchRequest>,
) -> Result<
    (
        StartStreamSearch,
        Option<std::time::Duration>,
        Vec<crate::geo::GeoRegion>,
    ),
    Status,
> {
    let start = match inbound.next().await.transpose()? {
        Some(StreamSearchRequest {
            payload: Some(stream_search_request::Payload::Start(start)),
        }) => start,
        _ => {
            return Err(Status::invalid_argument(
                "first StreamSearchRequest must be StartStreamSearch",
            ))
        }
    };
    if start.initial_floor.is_some_and(f32::is_nan) {
        return Err(Status::invalid_argument("initial_floor must not be NaN"));
    }
    check_prune_floor(
        start.prune_floor,
        start.floor_prune,
        (start.collapse_parents, start.exact_fp32_scan),
    )?;
    check_opportunistic_hops(
        start.max_opportunistic_hops,
        start.floor_prune,
        start.collapse_parents || start.exact_fp32_scan || start.include_rerank_candidate,
    )?;
    check_keep_rows(&start)?;
    check_widen_offer(&start)?;
    if start.inline_identities && start.collapse_parents {
        return Err(Status::invalid_argument(
            "collapse streams do not carry inline identities",
        ));
    }
    let timeout = start
        .identity_limits
        .as_ref()
        .map(crate::query_identity::validate_limits)
        .transpose()?;
    let geo_regions = validate_scan_filters(&start.geo_filters, start.filter.as_ref())?;
    Ok((start, timeout, geo_regions))
}

struct StreamDriver {
    state: Arc<RwLock<ShardState>>,
    slot_offset: u64,
    segment_pruning: bool,
    share_floors: bool,
    stream_poll_delay: Option<std::time::Duration>,
    stream_signals: Arc<std::sync::Mutex<HashMap<u64, Arc<StreamSignals>>>>,
    rerank_parallel: usize,
    rerank_slots: Arc<tokio::sync::Semaphore>,
    paused_walks: Arc<PausedWalks>,
}

async fn drive_stream_search(
    mut inbound: impl RequestLeg<StreamSearchRequest> + Send + 'static,
    tx: mpsc::Sender<Result<StreamSearchResponse, Status>>,
    drv: StreamDriver,
) {
    let received = std::time::Instant::now();
    let (start, identity_timeout, geo_regions) =
        match read_validated_stream_start(&mut inbound).await {
            Ok(validated) => validated,
            Err(status) => {
                let _ = tx.send(Err(status)).await;
                return;
            }
        };
    let identity_limits = start.identity_limits;
    let signals = Arc::new(StreamSignals::new(
        start.initial_floor.unwrap_or(f32::NEG_INFINITY),
    ));
    let udp_token = (start.floor_token != 0).then_some(start.floor_token);
    if let Some(token) = udp_token {
        drv.stream_signals
            .lock()
            .expect("stream signal registry poisoned")
            .insert(token, Arc::clone(&signals));
    }
    let identity_ready = Arc::new(AtomicBool::new(false));
    let identity_enabled = identity_limits.is_some();
    let (bar_slot, bar) = BarSlot::of(&start);
    let mut pump = spawn_stream_pump(
        inbound,
        Arc::clone(&signals),
        Arc::clone(&identity_ready),
        identity_enabled,
        bar_slot,
    );
    let scan_ctx = StreamScanCtx {
        state: drv.state,
        start,
        geo_regions,
        scan_tx: tx.clone(),
        scan_signals: Arc::clone(&signals),
        slot_offset: drv.slot_offset,
        segment_pruning: drv.segment_pruning,
        share_floors: drv.share_floors,
        stream_poll_delay: drv.stream_poll_delay,
        identity_enabled,
        paused_walks: drv.paused_walks,
        received,
    };
    let mut outcome = run_scan(scan_ctx, drv.rerank_parallel, drv.rerank_slots).await;
    if let Ok(Ok(scanned)) = &mut outcome {
        if let Some(waiting) = scanned.waiting.take() {
            let summary = std::mem::take(&mut scanned.summary);
            match widen_together(&tx, bar, waiting, summary).await {
                Ok(summary) => scanned.summary = summary,
                Err(status) => outcome = Ok(Err(status)),
            }
        }
    }
    if let Some(token) = udp_token {
        drv.stream_signals
            .lock()
            .expect("stream signal registry poisoned")
            .remove(&token);
    }
    finish_stream_outcome(
        &tx,
        &mut pump,
        &signals,
        &identity_ready,
        identity_limits,
        identity_timeout,
        outcome,
    )
    .await;
}

/// Run the scan on a blocking thread: an exact FP32 scan under `parallel`
/// of the rerank worker `slots`, any other scan on its own.
async fn run_scan(
    scan_ctx: StreamScanCtx,
    parallel: usize,
    slots: Arc<tokio::sync::Semaphore>,
) -> Result<StreamScanResult, tokio::task::JoinError> {
    if !scan_ctx.start.exact_fp32_scan {
        return tokio::task::spawn_blocking(move || run_stream_scan_blocking(scan_ctx)).await;
    }
    match slots.acquire_many_owned(parallel as u32).await {
        Ok(permits) => {
            tokio::task::spawn_blocking(move || {
                let _permits = permits;
                run_exact_fp32_stream_scan(scan_ctx, parallel)
            })
            .await
        }
        Err(_) => Ok(Err(Status::unavailable(
            "exact rerank worker budget closed",
        ))),
    }
}

async fn finish_stream_outcome(
    tx: &mpsc::Sender<Result<StreamSearchResponse, Status>>,
    pump: &mut tokio::task::JoinHandle<Result<Option<crate::pb::ResolveStreamIdentities>, Status>>,
    signals: &Arc<StreamSignals>,
    identity_ready: &AtomicBool,
    identity_limits: Option<StreamIdentityLimits>,
    identity_timeout: Option<std::time::Duration>,
    outcome: Result<StreamScanResult, tokio::task::JoinError>,
) {
    let deadline = identity_timeout.map(|t| std::time::Instant::now() + t);
    let exchange = async {
        let StreamScanned {
            mut summary,
            identities,
            ..
        } = outcome.map_err(|e| Status::internal(format!("stream scan panicked: {e}")))??;
        if let (Some(limits), Some(identities)) = (identity_limits, identities) {
            let ctx = IdentityExchangeCtx {
                limits,
                deadline: deadline.expect("identity timeout validated"),
                identities,
            };
            run_identity_step(tx, pump, signals, identity_ready, ctx, &mut summary).await?;
        } else if pump.is_finished() {
            (&mut *pump)
                .await
                .map_err(|e| Status::internal(format!("stream request task failed: {e}")))??;
        }
        tx.send(Ok(StreamSearchResponse {
            payload: Some(stream_search_response::Payload::Summary(summary)),
        }))
        .await
        .map_err(|_| Status::cancelled("response stream closed"))
    };
    let result = if let Some(timeout) = identity_timeout {
        tokio::select! {
            _ = tx.closed() => Err(Status::cancelled("identity response stream closed")),
            res = tokio::time::timeout(timeout, exchange) => res.unwrap_or_else(|_| {
                Err(Status::deadline_exceeded("stream identity resolution timed out"))
            }),
        }
    } else {
        exchange.await
    };
    pump.abort();
    if let Err(status) = result {
        signals.cancelled.store(true, AtomicOrdering::Release);
        let _ = tx.send(Err(status)).await;
    }
}

impl NodeServiceImpl {
    /// What one stream's driver takes from the service when it opens.
    fn stream_driver(&self) -> StreamDriver {
        StreamDriver {
            state: self.state.clone(),
            slot_offset: self.config.slot_offset,
            segment_pruning: self.knobs.segment_pruning(),
            share_floors: self.knobs.share_floors(),
            stream_poll_delay: self.stream_poll_delay,
            stream_signals: Arc::clone(&self.stream_signals),
            rerank_parallel: resolved_rerank_parallel(self.config.rerank_parallel),
            rerank_slots: Arc::clone(&self.rerank_slots),
            paused_walks: Arc::clone(&self.paused_walks),
        }
    }

    pub(in crate::node::rpc) async fn handle_stream_search(
        &self,
        request: Request<Streaming<StreamSearchRequest>>,
    ) -> Result<Response<<Self as NodeService>::StreamSearchStream>, Status> {
        crate::metrics::timed_stream(Route::StreamSearch, request, |request| async move {
            let inbound = ReadToEnd::new(request);
            let (tx, rx) = mpsc::channel::<Result<StreamSearchResponse, Status>>(64);
            tokio::spawn(drive_stream_search(inbound, tx, self.stream_driver()));
            Ok(Response::new(ReceiverStream::new(rx)))
        })
        .await
    }
}
