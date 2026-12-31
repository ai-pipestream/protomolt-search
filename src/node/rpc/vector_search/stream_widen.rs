//! A stream whose graph walks paused: it keeps them, without the shard's
//! lock, until its caller has heard from every shard of the query and says
//! what a row has to score to matter, or until the wait has another end.
//!
//! The walks go on over the images, the live rows and the identities the
//! scan began with. What a write does meanwhile changes nothing for them, as
//! it changes nothing for the rows that are already out: the whole answer is
//! of the moment the scan read the shard.

use std::sync::atomic::AtomicUsize;
use std::sync::Weak;

use tokio::sync::{oneshot, watch};

use super::scan_stamps::FloorTimes;
use super::stream_scan::{batch_response, BatchPacking, EmittedRows, StreamScanCtx};
use crate::hnsw::Resumed;
use crate::node::*;
use crate::pb::{StartStreamSearch, StreamUnsettled, StreamWidenBar, StreamWidening};
use crate::segmented_vectors::{FirstPass, PausedScan};
use crate::segments::OpenedSegmentSet;
use crate::vector::{QualityContract, VectorError, VectorStreamBatch};

#[cfg(test)]
#[path = "stream_widen_budget_tests.rs"]
mod budget_tests;

/// Refuse an offer to widen together that this stream cannot serve.
pub(crate) fn check_widen_offer(start: &StartStreamSearch) -> Result<(), Status> {
    let Some(offer) = &start.widen_together else {
        return Ok(());
    };
    let asked = [
        (start.collapse_parents, "collapse_parents"),
        (start.identity_limits.is_some(), "identity_limits"),
        (
            crate::vector::FloorPruneSpec::asked(
                start.floor_prune,
                start.floor_greediness_ppm,
                start.floor_clamp_min,
            ),
            "floor pruning",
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

/// The memory paused walks may hold together, and what they hold now.
pub(in crate::node) struct WalkBytes {
    most: usize,
    held: AtomicUsize,
}

impl WalkBytes {
    pub(in crate::node) fn new(most: usize) -> Arc<Self> {
        Arc::new(Self {
            most,
            held: AtomicUsize::new(0),
        })
    }

    /// The [`PAUSED_WALK_BYTES`] every shard service of this process shares.
    pub(in crate::node) fn of_process() -> Arc<Self> {
        static PROCESS: std::sync::OnceLock<Arc<WalkBytes>> = std::sync::OnceLock::new();
        Arc::clone(PROCESS.get_or_init(|| WalkBytes::new(PAUSED_WALK_BYTES)))
    }

    /// Count `bytes` in if they fit in what is left.
    // fetch_update is deprecated in favor of try_update from Rust 1.99, but the
    // Pi binaries are built on 1.97, which lacks try_update.
    #[allow(deprecated)]
    fn take(&self, bytes: usize) -> bool {
        let fits = |held: usize| held.checked_add(bytes).filter(|&sum| sum <= self.most);
        let taken = self
            .held
            .fetch_update(AtomicOrdering::AcqRel, AtomicOrdering::Acquire, fits);
        taken.is_ok()
    }
}

/// A shard service's paused walks: the memory they count against, which
/// the shards of a process share, and the sets of segments they paused on,
/// which are the shard's own.
pub(in crate::node) struct PausedWalks {
    bytes: Arc<WalkBytes>,
    /// The set of segments the last walk paused on, and how many sets walks
    /// have paused on so far.
    last: watch::Sender<(Weak<OpenedSegmentSet>, u64)>,
}

impl PausedWalks {
    pub(in crate::node) fn new(bytes: Arc<WalkBytes>) -> Self {
        Self {
            bytes,
            last: watch::Sender::new((Weak::new(), 0)),
        }
    }

    /// Count `bytes` of walks over `set` in until what comes back is
    /// dropped, if they fit in what is left. Walks that do not fit are not
    /// counted, so they take no room from others.
    pub(super) fn hold(
        self: &Arc<Self>,
        bytes: usize,
        set: &Arc<OpenedSegmentSet>,
    ) -> Option<Held> {
        if !self.bytes.take(bytes) {
            return None;
        }
        Some(Held {
            walks: Arc::clone(self),
            bytes,
            segments: self.note(set),
        })
    }

    /// A walk paused on `set`.
    fn note(&self, set: &Arc<OpenedSegmentSet>) -> Segments {
        self.last.send_if_modified(|(last, sets)| {
            // The weak reference keeps the address from being used again.
            let new = last.as_ptr() != Arc::as_ptr(set);
            if new {
                *last = Arc::downgrade(set);
                *sets += 1;
            }
            new
        });
        Segments {
            number: self.last.borrow().1,
            last: self.last.subscribe(),
        }
    }
}

/// The share of [`PausedWalks`] one stream holds.
pub(super) struct Held {
    walks: Arc<PausedWalks>,
    bytes: usize,
    segments: Segments,
}

/// The set of segments a walk paused on.
#[derive(Clone)]
struct Segments {
    number: u64,
    last: watch::Receiver<(Weak<OpenedSegmentSet>, u64)>,
}

impl Segments {
    /// Returns when walks have paused on two sets newer than this one. A
    /// walk keeps the images it goes on over when a flush or a compaction
    /// has replaced them. None waits longer than this, so together they keep
    /// the images of two sets at most, however many wait and however often
    /// the shard compacts.
    async fn outdated(mut self) {
        let until = self.number + 2;
        let _ = self.last.wait_for(|(_, sets)| *sets >= until).await;
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.walks
            .bytes
            .held
            .fetch_sub(self.bytes, AtomicOrdering::AcqRel);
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

    /// Go on with the walks that found a row late at or above `bar`, sending
    /// what they find, and count it into `summary`.
    fn go_on(self, bar: StreamWidenBar, summary: &mut StreamSearchSummary) -> Result<(), Status> {
        let Self { ctx, left } = self;
        let Left {
            scan,
            mut options,
            identities,
            mut floor_now,
            mut times,
            // Counted against the walks' memory until the walk has ended.
            held: _held,
        } = left;
        options.minimum_score = Some(ctx.live_floor());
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
                bar.score.unwrap_or(f32::NEG_INFINITY),
                &mut send,
                &mut || times.poll(&ctx, &mut floor_now),
            )
            .map_err(|e| Status::internal(e.to_string()))?;
        count_resumed(summary, went);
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

fn count_resumed(summary: &mut StreamSearchSummary, went: Resumed) {
    summary.emitted += went.emitted as u64;
    summary.blocks_scanned += went.scored as u64;
    summary.widest_beam = (summary.widest_beam).max(u32::try_from(went.beam).unwrap_or(u32::MAX));
    summary.beam_doublings = summary.beam_doublings.max(went.doublings);
    summary.entry_restarts = summary.entry_restarts.saturating_add(went.restarts);
    if let Some(widening) = &mut summary.widening {
        widening.went_on = u32::from(went.doublings > 0);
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
/// `summary` to the end of the scan. When the wait ends without a bar (its
/// time is up, the caller sends nothing more, or walks have paused
/// on two newer sets of segments since) the summary stands as it
/// is; when nobody reads the stream any more the walks end with it.
pub(super) async fn widen_together(
    tx: &BacklogTx<StreamSearchResponse>,
    bar: oneshot::Receiver<StreamWidenBar>,
    waiting: Waiting,
    mut summary: StreamSearchSummary,
) -> Result<StreamSearchSummary, Status> {
    let closed = || Status::cancelled("response stream closed");
    let until = waiting.until();
    let segments = waiting.left.held.segments.clone();
    let signals = Arc::clone(&waiting.ctx.scan_signals);
    let paused = StreamUnsettled {
        scan: Some(summary.clone()),
    };
    let asked = async {
        let payload = Some(stream_search_response::Payload::Unsettled(paused));
        tx.send(StreamSearchResponse { payload }).ok()?;
        bar.await.ok()
    };
    let bar = tokio::select! {
        biased;
        _ = tx.closed() => return Err(closed()),
        bar = asked => bar,
        _ = tokio::time::sleep_until(until) => None,
        () = segments.outdated() => None,
    };
    if signals.cancelled.load(AtomicOrdering::Acquire) {
        abandon(&mut summary);
        return Ok(summary);
    }
    let Some(bar) = bar else {
        if let Some(widening) = &mut summary.widening {
            widening.skipped_wait_ended = 1;
        }
        return Ok(summary);
    };
    tokio::task::spawn_blocking(move || waiting.go_on(bar, &mut summary).map(|()| summary))
        .await
        .map_err(|e| Status::internal(format!("widening the scan panicked: {e}")))?
}

#[cfg(test)]
mod count_tests {
    use super::*;

    /// A walk that went on adds what it did to what its scan said at the
    /// pause: its rows, its work, its widest beam, its doublings and the
    /// times it set out again from the entry.
    #[test]
    fn a_walk_that_went_on_adds_its_restarts_and_its_work() {
        let mut summary = StreamSearchSummary {
            emitted: 5,
            blocks_scanned: 100,
            widest_beam: 71,
            entry_restarts: 1,
            widening: Some(widening(true, false)),
            ..Default::default()
        };
        let went = Resumed {
            emitted: 3,
            scored: 40,
            doublings: 1,
            beam: 142,
            restarts: 2,
            stopped: false,
        };
        count_resumed(&mut summary, went);
        let s = &summary;
        let counts = (s.emitted, s.blocks_scanned, s.widest_beam, s.beam_doublings);
        assert_eq!((counts, s.entry_restarts), ((8, 140, 142, 1), 3));
        assert_eq!(summary.widening.unwrap().went_on, 1);
    }
}
