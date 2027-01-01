//! A stream whose graph walks paused: it keeps them, without the shard's
//! lock, until its caller has heard from every shard of the query and says
//! what a row has to score to matter, or until the wait has another end.
//!
//! The walks go on over the images, the live rows and the identities the
//! scan began with. What a write does meanwhile changes nothing for them, as
//! it changes nothing for the rows that are already out: the whole answer is
//! of the moment the scan read the shard.

use tokio::sync::oneshot;

use super::paused_walks::Held;
use super::scan_stamps::FloorTimes;
use super::stream_scan::{batch_response, BatchPacking, EmittedRows, StreamScanCtx};
use crate::hnsw::Resumed;
use crate::node::*;
use crate::pb::{StartStreamSearch, StreamUnsettled, StreamWidenBar, StreamWidening};
use crate::segmented_vectors::{FirstPass, PausedScan};
use crate::vector::{FloorPruneSpec, QualityContract, VectorError, VectorStreamBatch};

#[cfg(test)]
#[path = "stream_widen_count_tests.rs"]
mod count_tests;

#[cfg(test)]
#[path = "stream_widen_offer_tests.rs"]
mod offer_tests;

/// Refuse an offer to widen together that this stream cannot serve.
pub(crate) fn check_widen_offer(start: &StartStreamSearch) -> Result<(), Status> {
    let Some(offer) = &start.widen_together else {
        return Ok(());
    };
    let asked = [
        (start.collapse_parents, "collapse_parents"),
        (start.identity_limits.is_some(), "identity_limits"),
        (
            FloorPruneSpec::asked(
                start.floor_prune,
                start.floor_greediness_ppm,
                start.floor_clamp_min,
            ) && offer.first_depth.is_none(),
            "floor pruning without first_depth",
        ),
        (
            offer.first_depth.is_some() && start.prune_floor.is_some(),
            "a prune_floor beside first_depth",
        ),
        (
            offer.first_depth.is_some() && offer.best_scores > 0,
            "best_scores beside first_depth",
        ),
        (
            start.max_opportunistic_hops.is_some(),
            "max_opportunistic_hops",
        ),
        (start.exact_fp32_scan, "exact_fp32_scan"),
        (start.share_first_lambda.is_some(), "share_first_lambda"),
    ];
    if let Some((_, with)) = asked.iter().find(|(set, _)| *set) {
        return Err(Status::invalid_argument(format!(
            "widen_together is not served with {with}"
        )));
    }
    if offer.max_wait_ms == 0 {
        return Err(Status::invalid_argument(
            "widen_together.max_wait_ms must be at least 1",
        ));
    }
    if offer
        .first_depth
        .is_some_and(|first| first == 0 || first > start.candidate_depth.unwrap_or(0))
    {
        return Err(Status::invalid_argument(
            "widen_together.first_depth must be at least 1 and at most candidate_depth",
        ));
    }
    if offer.best_scores > start.candidate_depth.unwrap_or(0) {
        return Err(Status::invalid_argument(
            "widen_together.best_scores must not exceed candidate_depth",
        ));
    }
    Ok(())
}

/// Where a request task leaves the bar for the scan that waits for it. The
/// wait ends when this is dropped without one.
pub(crate) struct BarSlot {
    offered: bool,
    scan: Option<oneshot::Sender<StreamWidenBar>>,
}

impl BarSlot {
    /// The slot of a stream opened with `start`, and the scan's end of it.
    pub(crate) fn of(start: &StartStreamSearch) -> (Self, oneshot::Receiver<StreamWidenBar>) {
        let (scan, bar) = oneshot::channel();
        let slot = Self {
            offered: start.widen_together.is_some(),
            scan: Some(scan),
        };
        (slot, bar)
    }

    /// Leave `bar`. One that comes when nobody waits any more is dropped:
    /// it crossed the summary on its way.
    pub(crate) fn put(&mut self, bar: StreamWidenBar) -> Result<(), Status> {
        if !self.offered || bar.score.is_some_and(f32::is_nan) {
            return Err(Status::invalid_argument(
                "widen_bar needs a Start with widen_together, and a score that is not NaN",
            ));
        }
        if let Some(scan) = self.scan.take() {
            let _ = scan.send(bar);
        }
        Ok(())
    }
}

/// Run the scan's first beam. A walk that ends unsettled pauses when the
/// caller offered to widen together, and is kept if the node has room for
/// it; it widens at once if not. Without the offer, or on a provider that
/// cannot pause, every walk settles.
pub(super) fn first_pass(
    index: &VectorIndex,
    ctx: &StreamScanCtx,
    options: VectorSearchOptions<'_>,
    sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
    control: &mut dyn FnMut() -> VectorStreamControl,
) -> Result<(FirstPass, Option<Held>), VectorError> {
    let query = &ctx.start.vector;
    let walks = index.descriptor().quality_contract == QualityContract::ConfiguredAnn;
    let offer = ctx.start.widen_together.filter(|_| walks);
    let report = offer.map_or(0, |offer| offer.best_scores as usize);
    let options = first_beam(options, offer.and_then(|offer| offer.first_depth));
    let mut pass = if let Some(segments) = index.as_segmented().filter(|_| offer.is_some()) {
        segments.stream_pausing(query, options, report, sink, control)?
    } else if let Some(graph) = index.as_hnsw().filter(|_| offer.is_some()) {
        let (summary, best) = graph.stream_reporting(query, options, report, sink, control)?;
        FirstPass {
            best,
            at_once: summary.parts.beam_doublings > 0,
            ..FirstPass::settled(summary)
        }
    } else {
        // Nothing here can wait: the scan settles on what it knows alone.
        let summary = index.try_search_streaming_controlled(query, options, sink, control)?;
        return Ok((FirstPass::settled(summary), None));
    };
    let held = pass.paused.as_ref().zip(index.as_segmented());
    let held = held.and_then(|(scan, segments)| {
        let walks = &ctx.paused_walks;
        walks.hold(scan.bytes(), segments.snapshot())
    });
    if held.is_none() {
        if let Some(scan) = pass.paused.take() {
            let options = VectorSearchOptions {
                minimum_score: Some(ctx.live_floor()),
                ..options
            };
            scan.go_on(query, &options, f32::NEG_INFINITY, sink, control)?
                .count_into(&mut pass.summary);
            pass.at_once = true;
        }
    }
    Ok((pass, held))
}

/// The options of a walk's first beam when the offer names its depth: the
/// walk pauses there, to go on to the depth it was asked for. The first
/// beam prunes under no floor: a beam a floor cut short could neither pause
/// nor go deeper, and would end at the first depth.
fn first_beam(options: VectorSearchOptions<'_>, first: Option<u32>) -> VectorSearchOptions<'_> {
    let Some(first) = first else {
        return options;
    };
    VectorSearchOptions {
        candidate_depth: Some(first as usize),
        deepen_to: options.candidate_depth,
        floor_prune: options.floor_prune.map(|spec| FloorPruneSpec {
            enabled: false,
            ..spec
        }),
        ..options
    }
}

/// `options` for a scan of `start`, whose offer may name a first depth:
/// then it goes on to the depth it was asked for once it is told the bar.
fn deepening<'a>(
    options: VectorSearchOptions<'a>,
    start: &StartStreamSearch,
) -> VectorSearchOptions<'a> {
    let first = start.widen_together.and_then(|offer| offer.first_depth);
    VectorSearchOptions {
        deepen_to: first.and(options.candidate_depth),
        ..options
    }
}

/// What a scan leaves beside its summary when some of its walks paused.
pub(super) struct Left {
    pub(super) scan: PausedScan,
    /// The options the scan began with, but for its rows: each part keeps
    /// its own.
    pub(super) options: VectorSearchOptions<'static>,
    pub(super) identities: Option<crate::source_archive::IdentitySnapshot>,
    pub(super) floor_now: f32,
    pub(super) times: FloorTimes,
    pub(super) held: Held,
}

/// A paused stream, with all it needs to go on.
pub(super) struct Waiting {
    pub(super) ctx: StreamScanCtx,
    pub(super) left: Left,
}

impl Waiting {
    /// When the shard gives up waiting.
    fn until(&self) -> tokio::time::Instant {
        let offer = self.ctx.start.widen_together.as_ref();
        let wait = offer.map_or(0, |offer| u64::from(offer.max_wait_ms));
        (self.ctx.received + std::time::Duration::from_millis(wait)).into()
    }

    /// Go on as `how` says: with the walks that found a row late at or above
    /// the caller's bar, or with all of them. Sends what they find and counts
    /// it into `summary`.
    fn go_on(self, how: GoOn, summary: &mut StreamSearchSummary) -> Result<(), Status> {
        let Self { ctx, left } = self;
        let Left {
            scan,
            options,
            identities,
            mut floor_now,
            mut times,
            // Counted against the walks' memory until the walk has ended.
            held: _held,
        } = left;
        let options = VectorSearchOptions {
            minimum_score: Some(ctx.live_floor()),
            ..deepening(options, &ctx.start)
        };
        let packing = BatchPacking {
            slot_offset: ctx.slot_offset,
            parents: None,
            identities: identities.as_ref(),
            include_rerank_candidate: false,
        };
        let mut send = |batch: &VectorStreamBatch<'_>| {
            let batch = batch_response(batch, &packing, &mut EmittedRows::default());
            send_queued(&ctx.scan_tx, batch)
        };
        let went = scan
            .go_on(
                &ctx.start.vector,
                &options,
                how.bar(),
                &mut send,
                &mut || times.poll(&ctx, &mut floor_now),
            )
            .map_err(|e| Status::internal(e.to_string()))?;
        count_resumed(summary, went, how);
        summary.floor_raises_applied = times.raises();
        times.stamp(summary);
        summary.scan_end_micros = ctx.received.elapsed().as_micros() as u64;
        if went.stopped || ctx.scan_signals.cancelled.load(AtomicOrdering::Acquire) {
            abandon(summary);
        }
        Ok(())
    }
}

/// Queue `batch` without waiting for the reader, as every streamed scan
/// does: a client that stops reading holds no thread and no images, only
/// the messages it has not read, under the process's stream backlog.
fn send_queued(
    tx: &BacklogTx<StreamSearchResponse>,
    batch: StreamSearchResponse,
) -> VectorStreamControl {
    match tx.send(batch) {
        Ok(()) => VectorStreamControl::Continue,
        Err(_) => VectorStreamControl::Stop,
    }
}

/// The parent abandoned the scan: what is out is not certified.
fn abandon(summary: &mut StreamSearchSummary) {
    summary.status = crate::pb::QueryStatus::Warn as i32;
    summary.end_reason = crate::pb::StreamEndReason::Abandoned as i32;
}

/// How a paused scan goes on.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum GoOn {
    /// The caller told the bar.
    Told(StreamWidenBar),
    /// Nobody told one and the walks cannot be kept any longer: every walk
    /// goes on, as one the node had no room for does at once.
    Alone,
}

impl GoOn {
    /// What a row found late has to score for its walk to go on.
    fn bar(self) -> f32 {
        match self {
            Self::Told(bar) => bar.score.unwrap_or(f32::NEG_INFINITY),
            Self::Alone => f32::NEG_INFINITY,
        }
    }
}

fn count_resumed(summary: &mut StreamSearchSummary, went: Resumed, how: GoOn) {
    summary.emitted += went.emitted as u64;
    summary.blocks_scanned += went.scored as u64;
    summary.widest_beam = (summary.widest_beam).max(u32::try_from(went.beam).unwrap_or(u32::MAX));
    summary.beam_doublings = summary.beam_doublings.max(went.doublings);
    summary.entry_restarts = summary.entry_restarts.saturating_add(went.restarts);
    if let Some(widening) = &mut summary.widening {
        match how {
            GoOn::Told(_) => widening.went_on = u32::from(went.doublings > 0),
            GoOn::Alone => widening.at_once = 1,
        }
    }
}

/// What a settled or paused scan says of its part in widening together.
pub(super) fn widening(paused: bool, at_once: bool) -> StreamWidening {
    StreamWidening {
        paused: u32::from(paused),
        at_once: u32::from(at_once),
        ..Default::default()
    }
}

/// Tell the caller the scan has not settled, wait for its bar, and bring
/// `summary` to the end of the scan. When walks have paused on two newer
/// sets of segments since, the scan cannot be kept: it goes on at once with
/// every walk, as one the node had no room for does, if the caller takes
/// rows before it has told a bar (`StreamWidenOffer.rows_before_bar`). When
/// the wait ends otherwise without a bar (its time is up, the caller sends
/// nothing more, or that caller takes no rows yet) the summary stands as it
/// is, but for a scan under a first depth whose time is up: it goes on alone
/// too. When nobody reads the stream any more the walks end with it.
pub(super) async fn widen_together(
    tx: &BacklogTx<StreamSearchResponse>,
    bar: oneshot::Receiver<StreamWidenBar>,
    waiting: Waiting,
    mut summary: StreamSearchSummary,
) -> Result<StreamSearchSummary, Status> {
    let closed = || Status::cancelled("response stream closed");
    let until = waiting.until();
    let outdated = waiting.left.held.outdated();
    let signals = Arc::clone(&waiting.ctx.scan_signals);
    let offer = waiting.ctx.start.widen_together.as_ref();
    let alone = offer.is_some_and(|offer| offer.rows_before_bar);
    // Under a first depth the rows so far are a first beam, not an answer:
    // when the wait ends the walks go on alone rather than stop there.
    let deepens = offer.is_some_and(|offer| offer.first_depth.is_some());
    let paused = StreamUnsettled {
        scan: Some(summary.clone()),
    };
    let asked = async {
        let payload = Some(stream_search_response::Payload::Unsettled(paused));
        tx.send(StreamSearchResponse { payload }).ok()?;
        bar.await.ok()
    };
    let how = tokio::select! {
        biased;
        _ = tx.closed() => return Err(closed()),
        bar = asked => bar.map(GoOn::Told),
        _ = tokio::time::sleep_until(until) => (alone && deepens).then_some(GoOn::Alone),
        () = outdated => alone.then_some(GoOn::Alone),
    };
    if signals.cancelled.load(AtomicOrdering::Acquire) {
        abandon(&mut summary);
        return Ok(summary);
    }
    let Some(how) = how else {
        if let Some(widening) = &mut summary.widening {
            widening.skipped_wait_ended = 1;
        }
        return Ok(summary);
    };
    tokio::task::spawn_blocking(move || waiting.go_on(how, &mut summary).map(|()| summary))
        .await
        .map_err(|e| Status::internal(format!("widening the scan panicked: {e}")))?
}
