//! Blocking scan execution for `StreamSearch`.

use crate::node::*;
use crate::pb::StartStreamSearch;

use super::own_top::OwnTop;
use super::stream_widen::{first_pass, widening, Left, PausedWalks, Waiting};
use super::{collect_rerank_candidates, validate_query_dim};

pub(super) type StreamScanResult = Result<StreamScanned, Status>;

/// What a scan came to.
pub(super) struct StreamScanned {
    pub(super) summary: StreamSearchSummary,
    pub(super) identities: Option<crate::query_identity::ScanIdentities>,
    /// The walks of the scan that paused; the summary ends where they did.
    pub(super) waiting: Option<Waiting>,
}

pub(super) struct StreamScanCtx {
    pub state: Arc<RwLock<ShardState>>,
    pub start: StartStreamSearch,
    pub geo_regions: Vec<crate::geo::GeoRegion>,
    pub scan_tx: BacklogTx<StreamSearchResponse>,
    pub scan_signals: Arc<StreamSignals>,
    pub slot_offset: u64,
    pub segment_pruning: bool,
    pub share_floors: bool,
    pub stream_poll_delay: Option<std::time::Duration>,
    pub identity_enabled: bool,
    /// What the node's paused walks may hold.
    pub paused_walks: Arc<PausedWalks>,
    /// When the request reached the shard, for the floor timings.
    pub received: std::time::Instant,
}

impl StreamScanCtx {
    /// The floor the caller has shared by now.
    pub(super) fn live_floor(&self) -> f32 {
        if self.share_floors {
            f32::from_bits(self.scan_signals.floor.load(AtomicOrdering::Acquire))
        } else {
            f32::NEG_INFINITY
        }
    }

    /// Send a scoped scan's read receipt, when it has one, ahead of its rows.
    pub(super) fn send_read_receipt(
        &self,
        receipt: Option<crate::pb::VectorReadReceipt>,
    ) -> Result<(), Status> {
        let Some(receipt) = receipt else {
            return Ok(());
        };
        self.scan_tx
            .send(StreamSearchResponse {
                payload: Some(stream_search_response::Payload::ReadReady(receipt)),
            })
            .map_err(|_| Status::cancelled("scoped scan response closed"))
    }
}

fn build_stream_options<'a>(
    index: &VectorIndex,
    start: &StartStreamSearch,
    allow: Option<&'a crate::boolean_bits::Bits>,
    share_floors: bool,
) -> Result<(VectorSearchOptions<'a>, f32), Status> {
    let mut options = VectorSearchOptions::new();
    if let Some(a) = allow {
        options = options.with_bits(a);
    }
    if let Some(depth) = start.candidate_depth {
        options = options.with_candidate_depth(depth as usize);
    }
    if let Some(rows) = start.keep_rows {
        options = options.with_top_rows(rows as usize);
    }
    check_enumerate_threshold(index, start.enumerate_max_rows)?;
    if let Some(rows) = start.enumerate_max_rows {
        options = options.with_enumerate_max_rows(rows as usize);
    }
    if start.staged_selection {
        return Err(Status::failed_precondition(
            "staged top-k selection is served on the unary search route; a stream completes \
             as an exhaustive scan",
        ));
    }
    let controls = selection_controls(index, start.filter_strategy, start.enumerate_all, false)?;
    options.filter_routing = controls.filter_routing;
    if controls.enumerate_all {
        options.allow = Some(
            options
                .allow
                .unwrap_or(crate::vector::Mask::All(index.len())),
        );
        options.filter_regime = Some(crate::vector::FilterRegime::Enumerate);
        options.enumerate_max_rows = None;
    }
    if let Some(patience) =
        check_patience_options(index, start.patience_saturation_ppm, start.patience_hops)?
    {
        options = options.with_patience(patience);
    }
    if let Some(floor_prune) = check_floor_prune_options(
        index,
        start.floor_prune,
        start.floor_k,
        start.candidate_depth.unwrap_or(0),
        start.floor_share_ppm,
        start.floor_greediness_ppm,
        start.floor_clamp_min,
    )? {
        options = options.with_floor_prune(floor_prune);
    }
    if let Some(share_first) =
        check_share_first(start, options.floor_prune.is_some_and(|f| f.enabled))?
    {
        options = options.with_share_first(share_first);
    }
    if let Some(floor) = start.prune_floor {
        options = options.with_prune_floor(floor);
    }
    options.opportunistic_hops = start.max_opportunistic_hops.map(|hops| hops as usize);
    let mut floor_now = f32::NEG_INFINITY;
    if share_floors {
        if let Some(f) = start.initial_floor {
            options = options.with_initial_threshold(f);
            floor_now = f;
        }
    }
    Ok((options, floor_now))
}

/// The rows a stream sent, kept to resolve their rerank candidates.
#[derive(Default)]
pub(super) struct EmittedRows(Vec<(u32, f32)>);

impl EmittedRows {
    /// Leave only the rows that can still be in the answer. One that the
    /// scan's own top ruled out after it was sent is not selected, so its
    /// text is not read.
    pub(super) fn settle(&mut self, own: Option<&OwnTop>) {
        if let Some(floor) = own.and_then(OwnTop::floor) {
            self.0.retain(|(_, score)| *score >= floor);
        }
    }

    fn slots(self) -> impl Iterator<Item = u32> {
        self.0.into_iter().map(|(slot, _)| slot)
    }
}

/// What the packing of one batch reads besides the batch itself.
pub(super) struct BatchPacking<'a> {
    pub(super) slot_offset: u64,
    pub(super) parents: Option<&'a ParentMap>,
    /// The identities of the scan's own read, when the stream attaches each
    /// row's identity to the batch that carries the row.
    pub(super) identities: Option<&'a crate::source_archive::IdentitySnapshot>,
    pub(super) include_rerank_candidate: bool,
}

impl<'a> BatchPacking<'a> {
    pub(super) fn of(
        ctx: &StreamScanCtx,
        parents: Option<&'a ParentMap>,
        identities: Option<&'a crate::source_archive::IdentitySnapshot>,
    ) -> Self {
        Self {
            slot_offset: ctx.slot_offset,
            parents,
            identities,
            include_rerank_candidate: ctx.start.include_rerank_candidate,
        }
    }

    /// The bytes of one packed row.
    pub(super) fn stride(&self) -> usize {
        stream_stride(self.parents.is_some())
    }
}

/// The bytes a stream packs one row in: its id, its score, and in a collapse
/// its parent.
pub(super) fn stream_stride(collapse: bool) -> usize {
    if collapse {
        20
    } else {
        12
    }
}

/// Pack a batch's rows, and beside them one identity per row when the
/// stream carries identities inline. A row without an imported identity
/// carries an empty one, so the two lists stay parallel.
fn pack_stream_batch(
    batch: &crate::vector::VectorStreamBatch<'_>,
    packing: &BatchPacking<'_>,
    emitted: &mut EmittedRows,
) -> StreamSearchBatch {
    let mut hits = Vec::with_capacity(packing.stride() * batch.slots.len());
    let mut identities = Vec::new();
    for (&slot, &score) in batch.slots.iter().zip(batch.scores) {
        if slot < 0 {
            continue;
        }
        if packing.include_rerank_candidate {
            emitted.0.push((slot as u32, score));
        }
        hits.extend_from_slice(&(packing.slot_offset + slot as u64).to_le_bytes());
        hits.extend_from_slice(&score.to_le_bytes());
        if let Some(p) = packing.parents {
            hits.extend_from_slice(&p.rows[slot as usize].to_le_bytes());
        }
        if let Some(snapshot) = packing.identities {
            identities.push(snapshot.identity(slot as u32).unwrap_or_default());
        }
    }
    StreamSearchBatch {
        hits,
        identities,
        opportunistic: batch.opportunistic,
    }
}

pub(super) fn poll_stream_control(
    signals: &StreamSignals,
    stream_poll_delay: Option<std::time::Duration>,
    share_floors: bool,
    floor_now: &mut f32,
    raises: &mut u64,
) -> VectorStreamControl {
    if let Some(delay) = stream_poll_delay {
        std::thread::sleep(delay);
    }
    if signals.cancelled.load(AtomicOrdering::Acquire) {
        return VectorStreamControl::Stop;
    }
    if share_floors {
        let f = f32::from_bits(signals.floor.load(AtomicOrdering::Acquire));
        if f > *floor_now {
            *floor_now = f;
            *raises += 1;
            return VectorStreamControl::RaiseFloor(f);
        }
    }
    VectorStreamControl::Continue
}

/// The identities of the rows the scan reads, captured under its guard.
pub(super) fn scan_identity_snapshot(
    guard: &ShardState,
) -> Result<crate::source_archive::IdentitySnapshot, Status> {
    Ok(guard
        .bm25
        .as_ref()
        .map(Bm25Shard::identity_snapshot)
        .transpose()
        .map_err(Status::internal)?
        .unwrap_or_default())
}

pub(super) fn build_scan_identities(
    guard: &ShardState,
    slot_offset: u64,
    index_len: usize,
    allow: Option<crate::boolean_bits::Bits>,
    include_rerank_candidate: bool,
    emitted: EmittedRows,
) -> Result<crate::query_identity::ScanIdentities, Status> {
    let rerank_candidates =
        include_rerank_candidate.then(|| collect_rerank_candidates(guard, true, emitted.slots()));
    crate::query_identity::ScanIdentities::new(
        slot_offset,
        index_len,
        scan_identity_snapshot(guard)?,
        allow,
        rerank_candidates,
    )
}

pub(super) fn run_stream_scan_blocking(ctx: StreamScanCtx) -> StreamScanResult {
    let guard = read_shard(&ctx.state);
    let index = guard.index.as_ref().ok_or_else(|| {
        Status::failed_precondition("shard has no index yet (set calibration or add vectors)")
    })?;
    let dim = index
        .dim_opt()
        .ok_or_else(|| Status::failed_precondition("index has no vectors"))?;
    validate_query_dim(&ctx.start.vector, dim)?;
    let collapse = ctx.start.collapse_parents;
    let parents = collapse
        .then(|| guard.parent_map(ctx.slot_offset, index.len()))
        .transpose()?;
    let scoring_fingerprint = index.descriptor().scoring_fingerprint;
    if scoring_fingerprint.is_empty() {
        return Err(Status::failed_precondition(
            "vector backend has no scoring fingerprint",
        ));
    }
    let ((_, allow, prune), receipt) = guard.vector_scan_filters(
        index.len(),
        &ctx.start.geo_filters,
        &ctx.geo_regions,
        ctx.start.filter.as_ref(),
        VectorRead::of_stream(&ctx.start, ctx.slot_offset),
        ctx.segment_pruning,
    )?;
    ctx.send_read_receipt(receipt)?;
    let (summary, identities, left) = execute_stream_scan(
        &ctx,
        &guard,
        index,
        parents.as_ref(),
        allow,
        prune,
        scoring_fingerprint,
    )?;
    drop(guard);
    Ok(StreamScanned {
        summary,
        identities,
        waiting: left.map(|left| Waiting { ctx, left }),
    })
}

fn build_stream_summary(
    summary: crate::vector::VectorStreamSummary,
    cancelled: bool,
    raises: u64,
    (geo_columns_known, filter_columns_known): (Vec<bool>, Vec<bool>),
    scoring_fingerprint: String,
    prune: crate::segment_prune::PruneStats,
) -> StreamSearchSummary {
    let certified = summary.completed && !cancelled;
    let end_reason = if !certified {
        crate::vector::VectorStreamEndReason::Abandoned.to_proto()
    } else {
        summary.end_reason.to_proto()
    };
    StreamSearchSummary {
        status: crate::query_status::scan_status(certified) as i32,
        // One shard reports only its own scan; a relay counts its children.
        coverage: None,
        issues: Vec::new(),
        emitted: summary.emitted as u64,
        blocks_scanned: summary.units_scanned as u64,
        floor_raises_applied: raises,
        geo_columns_known,
        filter_columns_known,
        scoring_fingerprint,
        segments_total: prune.segments_total,
        segments_skipped: prune.segments_skipped,
        filter_regimes: summary.regimes.to_proto(),
        tail_enumerated_rows: summary.tail_enumerated_rows,
        patience_stopped: summary.patience_stopped,
        widest_beam: summary.parts.widest_beam,
        beam_doublings: summary.parts.beam_doublings,
        entry_restarts: summary.parts.entry_restarts,
        end_reason,
        floor_pruned: summary.floor_pruned,
        parts_total: summary.parts.total,
        parts_skipped: summary.parts.skipped,
        parts_walked: summary.parts.walked,
        parts_enumerated: summary.parts.enumerated,
        parts_scanned: summary.parts.scanned,
        parts_staged: summary.parts.staged,
        fp32_rows_scored: 0,
        fp32_logical_bytes: 0,
        fp32_pages_touched: 0,
        fp32_tasks: 0,
        parents_colocated: false,
        rows_version: Vec::new(),
        rows_retired: None,
        first_floor_micros: 0,
        first_floor: 0.0,
        last_floor_micros: 0,
        scan_end_micros: 0,
        widening: None,
        best_scores: Vec::new(),
        data_version: Vec::new(),
    }
}

pub(super) fn emit_stream_batch(
    batch: &crate::vector::VectorStreamBatch<'_>,
    ctx: &StreamScanCtx,
    packing: &BatchPacking<'_>,
    emitted: &mut EmittedRows,
) -> VectorStreamControl {
    let batch = batch_response(batch, packing, emitted);
    if ctx.scan_tx.send(batch).is_err() {
        VectorStreamControl::Stop
    } else {
        VectorStreamControl::Continue
    }
}

pub(super) fn batch_response(
    batch: &crate::vector::VectorStreamBatch<'_>,
    packing: &BatchPacking<'_>,
    emitted: &mut EmittedRows,
) -> StreamSearchResponse {
    let batch = pack_stream_batch(batch, packing, emitted);
    StreamSearchResponse {
        payload: Some(stream_search_response::Payload::Batch(batch)),
    }
}

/// The best rows a full scan cuts its batches by. A walk has rules of its
/// own for the rows it finds and when it ends.
fn own_top(
    index: &VectorIndex,
    start: &StartStreamSearch,
    parents: Option<&ParentMap>,
) -> Option<OwnTop> {
    let contract = index.descriptor().quality_contract;
    let exhaustive = contract == crate::vector::QualityContract::ExhaustiveQuantized;
    OwnTop::of(start, parents).filter(|_| exhaustive)
}

/// Send the rows of a batch that may be in an answer, and raise the scan's
/// floor to the shard's own.
fn emit_own_top(
    batch: &crate::vector::VectorStreamBatch<'_>,
    own: Option<&mut OwnTop>,
    ctx: &StreamScanCtx,
    packing: &BatchPacking<'_>,
    emitted: &mut EmittedRows,
) -> VectorStreamControl {
    let Some(own) = own else {
        return emit_stream_batch(batch, ctx, packing, emitted);
    };
    let kept = own.cut(batch);
    if !kept.slots.is_empty()
        && emit_stream_batch(&kept, ctx, packing, emitted) == VectorStreamControl::Stop
    {
        return VectorStreamControl::Stop;
    }
    own.trim(&ctx.scan_tx, packing.stride());
    own.floor().map_or(
        VectorStreamControl::Continue,
        VectorStreamControl::RaiseFloor,
    )
}

/// When a scan's floor rose: how often, the first raise's time and value,
/// and the last raise's time, in microseconds since the request arrived.
#[derive(Default)]
pub(super) struct FloorTimes {
    raises: u64,
    first: Option<(u64, f32)>,
    last_micros: u64,
}

impl FloorTimes {
    /// Poll the scan's control, noting when the floor `floor_now` rose.
    pub(super) fn poll(&mut self, ctx: &StreamScanCtx, floor_now: &mut f32) -> VectorStreamControl {
        let before = self.raises;
        let control = poll_stream_control(
            &ctx.scan_signals,
            ctx.stream_poll_delay,
            ctx.share_floors,
            floor_now,
            &mut self.raises,
        );
        if self.raises > before {
            let at = ctx.received.elapsed().as_micros() as u64;
            self.first.get_or_insert((at, *floor_now));
            self.last_micros = at;
        }
        control
    }

    pub(super) fn raises(&self) -> u64 {
        self.raises
    }

    pub(super) fn stamp(&self, terminal: &mut StreamSearchSummary) {
        if let Some((at, floor)) = self.first {
            terminal.first_floor_micros = at;
            terminal.first_floor = floor;
            terminal.last_floor_micros = self.last_micros;
        }
    }
}

/// Say which rows the scan read: whose they were, since which change, and
/// at which version of the shard's data.
pub(super) fn stamp_rows(
    terminal: &mut StreamSearchSummary,
    guard: &ShardState,
    start: &crate::pb::StartStreamSearch,
) -> Result<(), Status> {
    // Only a collapse scan answers, and from the guard it scanned under.
    terminal.parents_colocated = start.collapse_parents && guard.parents_colocated();
    let rows = guard.rows_read(&start.rows_since)?;
    terminal.rows_version = rows.version;
    terminal.rows_retired = rows.retired;
    terminal.data_version = guard.data_version_read(start.as_of.as_ref())?;
    Ok(())
}

/// A scan's summary, the identities it answers from, and what it left to go
/// on with.
type Executed = (
    StreamSearchSummary,
    Option<crate::query_identity::ScanIdentities>,
    Option<Left>,
);

/// The time a scan spends in its kernels: all of it but what the rows they
/// emit take.
struct KernelClock {
    started: std::time::Instant,
    paused: std::time::Duration,
}

impl KernelClock {
    fn start() -> Self {
        Self {
            started: std::time::Instant::now(),
            paused: std::time::Duration::ZERO,
        }
    }

    fn pause<T>(&mut self, work: impl FnOnce() -> T) -> T {
        let from = std::time::Instant::now();
        let done = work();
        self.paused += from.elapsed();
        done
    }

    fn nanos(&self) -> u64 {
        let active = self.started.elapsed().saturating_sub(self.paused);
        u64::try_from(active.as_nanos()).unwrap_or(u64::MAX)
    }
}

/// Count the scan as a unary one is counted: in the process counters, and
/// as one sample of the node's scan rate.
fn observe_stream(
    index: &VectorIndex,
    summary: &crate::vector::VectorStreamSummary,
    raises: u64,
    nanos: u64,
) {
    crate::metrics::record_scan(&ScanStats {
        chunk_calls: summary.units_scanned as u32,
        candidates_collected: summary.emitted as u64,
        floor_updates_applied: raises,
        ..Default::default()
    });
    let bytes = summary.rows_scanned as u64 * crate::chunked::index_row_bytes(index);
    observe_scan(bytes, nanos);
}

fn execute_stream_scan(
    ctx: &StreamScanCtx,
    guard: &ShardState,
    index: &VectorIndex,
    parents: Option<&ParentMap>,
    allow: Option<crate::boolean_bits::Bits>,
    prune: crate::segment_prune::PruneStats,
    scoring_fingerprint: String,
) -> Result<Executed, Status> {
    let filter = ctx.start.filter.as_ref();
    let known = filter_known_flags(guard.bm25.as_ref(), &ctx.start.geo_filters, filter);
    let (options, mut floor_now) =
        build_stream_options(index, &ctx.start, allow.as_ref(), ctx.share_floors)?;
    let mut times = FloorTimes::default();
    let mut emitted = EmittedRows::default();
    let inline_identities = ctx
        .start
        .inline_identities
        .then(|| scan_identity_snapshot(guard))
        .transpose()?;
    let packing = BatchPacking::of(ctx, parents, inline_identities.as_ref());
    let mut own = own_top(index, &ctx.start, parents);
    let mut clock = KernelClock::start();
    let (pass, held) = first_pass(
        index,
        ctx,
        options,
        &mut |batch| clock.pause(|| emit_own_top(batch, own.as_mut(), ctx, &packing, &mut emitted)),
        &mut || times.poll(ctx, &mut floor_now),
    )
    .map_err(|e| Status::invalid_argument(e.to_string()))?;
    observe_stream(index, &pass.summary, times.raises(), clock.nanos());
    emitted.settle(own.as_ref());
    let identities = ctx
        .identity_enabled
        .then(|| {
            build_scan_identities(
                guard,
                ctx.slot_offset,
                index.len(),
                allow,
                ctx.start.include_rerank_candidate,
                emitted,
            )
        })
        .transpose()?;
    let mut terminal = build_stream_summary(
        pass.summary,
        ctx.scan_signals.cancelled.load(AtomicOrdering::Acquire),
        times.raises,
        known,
        scoring_fingerprint,
        prune,
    );
    if let Some(own) = &own {
        terminal.emitted = own.kept();
    }
    times.stamp(&mut terminal);
    terminal.scan_end_micros = ctx.received.elapsed().as_micros() as u64;
    stamp_rows(&mut terminal, guard, &ctx.start)?;
    let paused = pass.paused.zip(held).filter(|_| terminal.certified());
    if ctx.start.widen_together.is_some() {
        terminal.widening = Some(widening(paused.is_some(), pass.at_once));
        terminal.best_scores = pass.best;
    }
    let Some((scan, held)) = paused else {
        return Ok((terminal, identities, None));
    };
    let left = Left {
        scan,
        options: build_stream_options(index, &ctx.start, None, ctx.share_floors)?.0,
        identities: inline_identities,
        floor_now,
        times,
        held,
    };
    Ok((terminal, identities, Some(left)))
}

/// The share-first walk the request asks for: both numbers or neither,
/// finite and not negative, and only on a pruning walk, since the share
/// it sizes its first beam by is the floor-prune share.
fn check_share_first(
    start: &StartStreamSearch,
    floor_prune: bool,
) -> Result<Option<crate::vector::ShareFirst>, Status> {
    let (lambda, spare) = match (start.share_first_lambda, start.share_first_spare) {
        (None, None) => return Ok(None),
        (Some(lambda), Some(spare)) => (lambda, spare),
        _ => {
            return Err(Status::invalid_argument(
                "share_first_lambda and share_first_spare are set together",
            ));
        }
    };
    if !(lambda.is_finite() && lambda >= 0.0 && spare.is_finite() && spare >= 0.0) {
        return Err(Status::invalid_argument(
            "share_first_lambda and share_first_spare must be finite and not negative",
        ));
    }
    if !floor_prune {
        return Err(Status::invalid_argument(
            "share_first_lambda and share_first_spare require floor_prune = true",
        ));
    }
    Ok(Some(crate::vector::ShareFirst { lambda, spare }))
}
