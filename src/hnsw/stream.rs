//! Streaming search: every allowed row a walk or an enumerate pass scores
//! exactly at or above the floor, emitted in batches under a control.

use std::ops::ControlFlow;

use crate::vector::{
    FilterRegime, FilterRegimeCounts, Mask, PartCounts, VectorError, VectorProvider,
    VectorSearchOptions, VectorStreamBatch, VectorStreamControl, VectorStreamEndReason,
    VectorStreamSummary,
};

use super::distance::prefetch;
use super::graph::{self, with_scratch, Hook, Walk};
use super::plan::Plan;
use super::stream_hook::{LiveClamp, StreamHook};
use super::{HnswIndex, HNSW};

/// Rows the enumerate regime streams between polls of the control.
const STREAM_POLL_ROWS: usize = 16;

/// How one query of a stream was answered.
struct QueryOutcome {
    /// Work units the query spent: rows scored.
    scored: usize,
    /// False when a stop ended the query early.
    completed: bool,
    reason: VectorStreamEndReason,
    answered: Option<FilterRegime>,
    budget_handoff: bool,
    enumerated_part: bool,
}

impl QueryOutcome {
    /// An enumerate pass that ends the query, alone or after a walk;
    /// `scored` counts every row the query scored.
    fn enumerated(answered: Option<FilterRegime>, scored: usize, completed: bool) -> Self {
        Self {
            scored,
            completed,
            reason: VectorStreamEndReason::Exhausted,
            answered,
            budget_handoff: false,
            enumerated_part: true,
        }
    }
}

/// The running totals of a stream across its queries.
#[derive(Default)]
struct StreamTotals {
    emitted: usize,
    units: usize,
    regimes: FilterRegimeCounts,
    tail_enumerated_rows: u64,
    patience_stopped: u32,
    floor_pruned: u32,
    enumerated_part: bool,
}

impl StreamTotals {
    /// Count one query's outcome and the rows its hook emitted.
    fn absorb(&mut self, outcome: &QueryOutcome, emitted: usize) {
        self.enumerated_part |= outcome.enumerated_part;
        if outcome.budget_handoff {
            self.regimes.count_budget_handoff();
        } else if let Some(regime) = outcome.answered {
            self.regimes.count(regime);
        }
        self.units += outcome.scored;
        self.emitted += emitted;
    }

    fn into_summary(
        self,
        query_count: usize,
        (completed, end_reason): (bool, VectorStreamEndReason),
        parts: PartCounts,
        local_kth: Option<f32>,
    ) -> VectorStreamSummary {
        VectorStreamSummary {
            query_count,
            emitted: self.emitted,
            units_scanned: self.units,
            completed,
            end_reason,
            parts,
            regimes: self.regimes,
            tail_enumerated_rows: self.tail_enumerated_rows,
            patience_stopped: self.patience_stopped,
            floor_pruned: self.floor_pruned,
            local_kth,
        }
    }
}

impl HnswIndex {
    /// Score one chunk of at most `STREAM_POLL_ROWS` rows into `hook`,
    /// prefetching the rows `ahead`, and poll the control after a full
    /// chunk. With a finite floor the chunk is scored by the SIMD kernel
    /// first and only the rows its error bound cannot rule out reach the
    /// scalar scorer; without one every row goes to the scalar scorer
    /// directly, with no kernel score (NaN). Returns whether the pass continues.
    fn stream_rows_chunk<L: graph::LinkCells + ?Sized>(
        view: &graph::View<'_, L>,
        chunk: &[u32],
        ahead: &[u32],
        hook: &mut StreamHook<'_>,
        total: &mut usize,
    ) -> bool {
        let lines = view.kernel.prefetch_lines(view.dim);
        let batch = view.kernel.batch_width();
        for &node in &ahead[..ahead.len().min(batch)] {
            prefetch(view.row(node), lines);
        }
        if hook.useful_floor().is_finite() {
            let mut simd_scores = [0.0f32; STREAM_POLL_ROWS];
            view.kernel.score_nodes(
                hook.query,
                view.rows,
                view.dim,
                chunk,
                lines,
                &mut simd_scores[..chunk.len()],
            );
            for (&node, &simd_score) in chunk.iter().zip(&simd_scores[..chunk.len()]) {
                if hook.stopped {
                    return false;
                }
                *total += 1;
                hook.scored(node, simd_score, view.row(node));
            }
        } else {
            for &node in chunk {
                if hook.stopped {
                    return false;
                }
                *total += 1;
                hook.scored(node, f32::NAN, view.row(node));
            }
        }
        if hook.stopped {
            return false;
        }
        chunk.len() < STREAM_POLL_ROWS || hook.hop()
    }

    /// The enumerate regime of a stream: every allowed row `skip` does not
    /// name, in row order. When a finite prefilter floor is active (see
    /// [`StreamHook::useful_floor`]), chunks of
    /// `STREAM_POLL_ROWS` rows are pre-filtered with the SIMD kernel using
    /// the exact error bound before invoking the scalar scorer; when no
    /// floor is active yet, rows go directly to the scalar scorer to avoid
    /// double-scoring. The control is polled every `STREAM_POLL_ROWS` rows.
    /// Returns the rows scored and whether the pass finished.
    fn stream_rows(
        &self,
        allow: Mask<'_>,
        skip: impl Fn(u32) -> bool,
        hook: &mut StreamHook<'_>,
    ) -> (usize, bool) {
        with_view!(self, |view| {
            let mut cur = [0u32; STREAM_POLL_ROWS];
            let mut cur_len = 0usize;
            let mut next = [0u32; STREAM_POLL_ROWS];
            let mut next_len = 0usize;
            let mut total = 0usize;
            let flow = allow.try_for_each(|row| {
                let node = row as u32;
                if skip(node) {
                    return ControlFlow::Continue(());
                }
                if cur_len < STREAM_POLL_ROWS {
                    cur[cur_len] = node;
                    cur_len += 1;
                } else {
                    next[next_len] = node;
                    next_len += 1;
                    if next_len == STREAM_POLL_ROWS {
                        let ok = Self::stream_rows_chunk(
                            &view,
                            &cur[..cur_len],
                            &next[..next_len],
                            hook,
                            &mut total,
                        );
                        if !ok {
                            return ControlFlow::Break(());
                        }
                        cur = next;
                        cur_len = next_len;
                        next_len = 0;
                    }
                }
                ControlFlow::Continue(())
            });
            if flow.is_continue()
                && (cur_len == 0
                    || Self::stream_rows_chunk(
                        &view,
                        &cur[..cur_len],
                        &next[..next_len],
                        hook,
                        &mut total,
                    ))
                && next_len > 0
            {
                let _ = Self::stream_rows_chunk(&view, &next[..next_len], &[], hook, &mut total);
            }
            (total, !hook.stopped)
        })
    }

    /// One query of a stream under `plan`, reported through `hook`: the
    /// enumerate regime, or a walk that an enumerate pass over the allowed
    /// rows it did not reach finishes when it gives the query up.
    fn stream_query(
        &self,
        ef: usize,
        plan: &Plan<'_>,
        hook: &mut StreamHook<'_>,
        scratch: &mut graph::Scratch,
        totals: &mut StreamTotals,
    ) -> QueryOutcome {
        if !self.is_graph_linked() {
            let allow = plan.allow.unwrap_or(Mask::All(self.len()));
            let (rows, done) = self.stream_rows(allow, |_| false, hook);
            totals.tail_enumerated_rows = totals.tail_enumerated_rows.saturating_add(rows as u64);
            let answered = plan.regime.map(|_| FilterRegime::Enumerate);
            return QueryOutcome::enumerated(answered, rows, done);
        }
        if let (Some(FilterRegime::Enumerate), Some(allow)) = (plan.regime, plan.allow) {
            let (rows, done) = self.stream_rows(allow, |_| false, hook);
            return QueryOutcome::enumerated(plan.regime, rows, done);
        }
        let patience = plan.patience(ef);
        let (_, stats, walk) = match hook.share_first_ef.filter(|_| plan.allow.is_none()) {
            Some(ef1) => {
                let p1 = plan.patience(ef1);
                // Trial measurement: hold a preset floor back until the
                // share beam is out, as if the cutoff arrived only then.
                let held = hold_floor().then(|| std::mem::replace(hook.floor, f32::NEG_INFINITY));
                // The share beam runs to its end before the live floor may
                // prune the walk; the clamp then takes up what it scored.
                let clamp = hook.live_clamp.take();
                let query = hook.query;
                let mut recording = Recording {
                    inner: &mut *hook,
                    rows: Vec::new(),
                };
                let (_, mut stats, walk) =
                    self.walk_plan(query, ef1, p1, plan, scratch, &mut recording);
                // Every row the share beam scored, best first, up to the
                // full beam: the widened walk starts from all of them.
                let mut res = recording.rows;
                hook.live_clamp = clamp.map(|mut clamp| {
                    for r in &res {
                        clamp.offer(r.score);
                    }
                    clamp
                });
                res.sort_unstable_by(|a, b| b.score.total_cmp(&a.score).then(a.node.cmp(&b.node)));
                res.truncate(ef);
                if let Some(held) = held {
                    *hook.floor = hook.floor.max(held);
                }
                hook.clamp_floor_changed();
                if walk != Walk::Completed && walk != Walk::FloorPruned {
                    (res, stats, walk)
                } else {
                    // Publish the share at once and take up any cutoff the
                    // coordinator has sent before widening.
                    hook.flush();
                    if tag_late() {
                        hook.opportunistic();
                    }
                    if !hook.hop() {
                        (res, stats, Walk::Stopped)
                    } else {
                        let before = stats.scored;
                        let (res, walk) =
                            self.widen_plan(hook.query, ef, plan, &res, scratch, hook, &mut stats);
                        if std::env::var("PROTOMOLT_TRIAL_DEBUG").is_ok() {
                            if let Some(c) = hook.live_clamp.as_ref() {
                                eprintln!(
                                    "widen: ef1 {ef1} ef {ef} scored {} then {} walk {walk:?} clamp {:?} floor {} current {}",
                                    before,
                                    stats.scored - before,
                                    c.state(),
                                    *hook.floor,
                                    graph::Hook::current_floor(&*hook)
                                );
                            }
                        }
                        (res, stats, walk)
                    }
                }
            }
            None => self.walk_plan(hook.query, ef, patience, plan, scratch, hook),
        };
        let walked = stats.scored as usize;
        match (walk, plan.allow) {
            (Walk::Far, Some(allow)) => {
                let (rows, done) = self.stream_rows(allow, |_| false, hook);
                QueryOutcome::enumerated(Some(FilterRegime::Enumerate), walked + rows, done)
            }
            // The walk already emitted the rows it reached.
            (Walk::Short | Walk::Budget, Some(allow)) => {
                let (rows, done) = self.stream_rows(allow, |row| scratch.seen(row), hook);
                QueryOutcome {
                    budget_handoff: walk == Walk::Budget,
                    ..QueryOutcome::enumerated(Some(FilterRegime::Enumerate), walked + rows, done)
                }
            }
            (walk, _) => {
                if walk == Walk::Patience {
                    totals.patience_stopped = totals.patience_stopped.saturating_add(1);
                }
                if walk == Walk::FloorPruned {
                    totals.floor_pruned = totals.floor_pruned.saturating_add(1);
                }
                QueryOutcome {
                    scored: walked,
                    completed: walk != Walk::Stopped,
                    reason: if walk == Walk::FloorPruned {
                        VectorStreamEndReason::FloorPruned
                    } else {
                        VectorStreamEndReason::WalkConverged
                    },
                    answered: if scratch.walked_plain() {
                        Some(FilterRegime::Plain)
                    } else {
                        plan.regime
                    },
                    budget_handoff: false,
                    enumerated_part: false,
                }
            }
        }
    }

    pub(super) fn part_summary(
        &self,
        query_count: usize,
        completed: bool,
        (plan, ef): (&Plan<'_>, usize),
        enumerated_part: bool,
    ) -> PartCounts {
        if self.is_empty() || query_count == 0 {
            return PartCounts::default();
        }
        if plan.allow.is_some() && plan.allowed == 0 {
            return PartCounts {
                total: 1,
                skipped: 1,
                ..Default::default()
            };
        }
        if !completed {
            return PartCounts {
                total: 1,
                ..Default::default()
            };
        }
        let widest_beam = if enumerated_part { 0 } else { ef };
        PartCounts {
            total: 1,
            enumerated: u32::from(enumerated_part),
            walked: u32::from(!enumerated_part),
            widest_beam: u32::try_from(widest_beam).unwrap_or(u32::MAX),
            ..Default::default()
        }
    }

    /// The streaming search of [`VectorProvider::search_streaming_controlled`].
    /// With an opportunistic bound every query's deterministic walk runs
    /// first and suspends its opportunistic phase; the phases follow once
    /// every deterministic row is out, so a stop during them costs none.
    pub(super) fn stream_search(
        &self,
        queries: &[f32],
        options: VectorSearchOptions<'_>,
        sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Result<VectorStreamSummary, VectorError> {
        let (mut summary, deferred) = self.stream_deferred(queries, options, sink, control)?;
        if summary.completed && !deferred.is_empty() {
            let (emitted, scored) =
                self.stream_resume(queries, options, deferred, sink, control)?;
            summary.emitted += emitted;
            summary.units_scanned += scored;
        }
        Ok(summary)
    }

    /// The beam of a stream at the request's candidate depth.
    fn stream_ef(&self, options: &VectorSearchOptions<'_>) -> Result<usize, VectorError> {
        let depth = options.candidate_depth.ok_or_else(|| {
            VectorError::new(format!(
                "{HNSW} streaming search needs the request's candidate depth; the beam is not \
                 part of the backend config"
            ))
        })?;
        if depth == 0 {
            return Err(VectorError::new(format!(
                "{HNSW} streaming search was given candidate depth 0"
            )));
        }
        Ok(self.query_beam(depth))
    }

    /// Stream every query's deterministic walk, suspending each walk's
    /// opportunistic phase at its deterministic end: the summary, and the
    /// suspended phases for [`Self::stream_resume`].
    pub(crate) fn stream_deferred(
        &self,
        queries: &[f32],
        options: VectorSearchOptions<'_>,
        sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Result<(VectorStreamSummary, DeferredWalks), VectorError> {
        let query_count = self.check_queries(queries)?;
        let ef = self.stream_ef(&options)?;
        let node_bits = self.node_allow_bits(options.allow)?;
        let effective_options = match &node_bits {
            Some(bits) => VectorSearchOptions {
                allow: Some(Mask::Bits(bits)),
                ..options
            },
            None => options,
        };
        let plan = Plan {
            defer_opportunistic: true,
            ..self.plan(ef, &effective_options)?
        };
        let n2r = self.node_to_row_slice();
        let prune = effective_options.prune_floor.unwrap_or(f32::NEG_INFINITY);
        let mut floor = effective_options.minimum_score.unwrap_or(f32::NEG_INFINITY);
        let mut local_kth = None;
        let mut totals = StreamTotals::default();
        let mut stopped = false;
        let mut end_reason = VectorStreamEndReason::Unspecified;
        let mut deferred = DeferredWalks::default();
        with_scratch(|scratch| {
            for (index, query) in queries.chunks_exact(self.dim).enumerate() {
                let local_k = local_top_k(&effective_options, query_count);
                let hook = StreamHook::new(
                    (index, query),
                    n2r,
                    (prune, &mut floor),
                    (local_k, options.top_rows),
                    self.kernel_slack(query),
                    sink,
                    control,
                );
                let share_first = share_first_ef(&effective_options, ef, self.len());
                let margin = share_first_margin(&effective_options, self.len());
                // A share-first walk's live floor never cuts tighter than its
                // own share beam: the floor is the lower of the shared one and
                // the share beam's last row. Where the share beam is no
                // narrower than the walk (one shard, or a small k), the walk
                // keeps its whole beam and the live floor does not cut.
                let clamp = share_first.map(|ef1| LiveClamp::new(ef1, ef, margin));
                let mut hook = match clamp {
                    Some(clamp) => hook.with_live_clamp(clamp),
                    None => hook,
                };
                hook.share_first_ef = share_first;
                let outcome = self.stream_query(ef, &plan, &mut hook, scratch, &mut totals);
                deferred.walks.push(scratch.suspended.take());
                hook.flush();
                local_kth = hook.local_kth();
                totals.absorb(&outcome, hook.emitted);
                if !outcome.completed || hook.stopped {
                    stopped = true;
                    end_reason = VectorStreamEndReason::Abandoned;
                    break;
                }
                end_reason = end_reason.merge(outcome.reason);
            }
        });
        if !stopped && end_reason == VectorStreamEndReason::Unspecified {
            end_reason = VectorStreamEndReason::Exhausted;
        }
        let parts = self.part_summary(query_count, !stopped, (&plan, ef), totals.enumerated_part);
        let summary = totals.into_summary(query_count, (!stopped, end_reason), parts, local_kth);
        Ok((summary, deferred))
    }

    /// Stream the opportunistic phases [`Self::stream_deferred`] suspended,
    /// under the same `options`: every row is tagged opportunistic, none is
    /// tracked for a local floor, and a stop ends only these phases. The
    /// rows emitted and scored.
    pub(crate) fn stream_resume(
        &self,
        queries: &[f32],
        options: VectorSearchOptions<'_>,
        deferred: DeferredWalks,
        sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Result<(usize, usize), VectorError> {
        let ef = self.stream_ef(&options)?;
        let node_bits = self.node_allow_bits(options.allow)?;
        let effective_options = match &node_bits {
            Some(bits) => VectorSearchOptions {
                allow: Some(Mask::Bits(bits)),
                ..options
            },
            None => options,
        };
        let plan = self.plan(ef, &effective_options)?;
        let n2r = self.node_to_row_slice();
        let prune = effective_options.prune_floor.unwrap_or(f32::NEG_INFINITY);
        let mut floor = effective_options.minimum_score.unwrap_or(f32::NEG_INFINITY);
        let (mut emitted, mut scored) = (0, 0);
        with_scratch(|scratch| {
            let walks = queries.chunks_exact(self.dim).zip(deferred.walks);
            for (index, (query, walk)) in walks.enumerate() {
                let Some(suspended) = walk else {
                    continue;
                };
                let mut hook = StreamHook::new(
                    (index, query),
                    n2r,
                    (prune, &mut floor),
                    (None, None),
                    self.kernel_slack(query),
                    sink,
                    control,
                );
                let stats = self.resume_plan(query, ef, &plan, suspended, scratch, &mut hook);
                hook.flush();
                emitted += hook.emitted;
                scored += stats.scored as usize;
                if hook.stopped {
                    break;
                }
            }
        });
        Ok((emitted, scored))
    }
}

/// The opportunistic phases a deferred stream suspended, one entry per
/// query: `None` where the walk kept nothing past its deterministic end.
#[derive(Default)]
pub(crate) struct DeferredWalks {
    walks: Vec<Option<graph::Suspended>>,
}

impl DeferredWalks {
    /// No walk left an opportunistic phase.
    pub(crate) fn is_empty(&self) -> bool {
        self.walks.iter().all(Option::is_none)
    }
}

/// The rank of the local floor a single-query pruning stream tracks for
/// the shard's later segments; `None` when nothing will read it.
fn local_top_k(options: &VectorSearchOptions<'_>, query_count: usize) -> Option<usize> {
    options
        .floor_prune
        .filter(|spec| spec.enabled && spec.floor_k > 0 && query_count == 1)
        .map(|spec| spec.floor_k)
}

/// Trial: the share-sized first beam, `k·p + λ·sqrt(k·p·(1−p))` with
/// `λ` from `PROTOMOLT_TRIAL_SHARE_FIRST_LAMBDA`, for an unfiltered walk
/// whose request shares a floor; `None` when unset or not narrower.
///
/// `PROTOMOLT_TRIAL_SHARE_FIRST_SPARE` adds `c·sqrt(eligible)` rows for
/// what the graph itself misses at a beam that size.
fn share_first_ef(options: &VectorSearchOptions<'_>, ef: usize, eligible: usize) -> Option<usize> {
    let shape = options.share_first.or_else(env_share_first)?;
    let spec = options.floor_prune.filter(|spec| spec.enabled)?;
    let p = (f64::from(spec.share_ppm) / 1_000_000.0).clamp(0.0, 1.0);
    let kp = spec.floor_k as f64 * p;
    let ef1 = (kp
        + f64::from(shape.lambda) * (kp * (1.0 - p)).max(0.0).sqrt()
        + f64::from(shape.spare) * (eligible as f64).sqrt())
    .ceil() as usize;
    let ef1 = ef1.max(super::EF_FLOOR);
    (ef1 < ef).then_some(ef1)
}

/// Trial: what a share-first beam keeps past the share itself,
/// `lambda * sqrt(k*p*(1-p)) + spare * sqrt(eligible)`; zero when the walk
/// is not share-first.
fn share_first_margin(options: &VectorSearchOptions<'_>, eligible: usize) -> usize {
    let (Some(shape), Some(spec)) = (
        options.share_first.or_else(env_share_first),
        options.floor_prune.filter(|spec| spec.enabled),
    ) else {
        return 0;
    };
    let p = (f64::from(spec.share_ppm) / 1_000_000.0).clamp(0.0, 1.0);
    let kp = spec.floor_k as f64 * p;
    (f64::from(shape.lambda) * (kp * (1.0 - p)).max(0.0).sqrt()
        + f64::from(shape.spare) * (eligible as f64).sqrt())
    .ceil() as usize
}

/// Trial measurement: the share-first shape from
/// `PROTOMOLT_TRIAL_SHARE_FIRST_LAMBDA` and `..._SPARE` when the request
/// names none.
fn env_share_first() -> Option<crate::vector::ShareFirst> {
    static S: std::sync::OnceLock<Option<crate::vector::ShareFirst>> = std::sync::OnceLock::new();
    *S.get_or_init(|| {
        let var = |name: &str| std::env::var(name).ok().and_then(|v| v.parse::<f32>().ok());
        Some(crate::vector::ShareFirst {
            lambda: var("PROTOMOLT_TRIAL_SHARE_FIRST_LAMBDA")?,
            spare: var("PROTOMOLT_TRIAL_SHARE_FIRST_SPARE").unwrap_or(0.0),
        })
    })
}

/// Trial: a hook that keeps every row it is told about, for the widened
/// walk of a share-first search.
struct Recording<'h, H: Hook> {
    inner: &'h mut H,
    rows: Vec<graph::Scored>,
}

impl<H: Hook> Hook for Recording<'_, H> {
    fn scored(&mut self, node: u32, score: f32, row: &[f32]) {
        self.rows.push(graph::Scored { score, node });
        self.inner.scored(node, score, row);
    }

    fn hop(&mut self) -> bool {
        self.inner.hop()
    }

    fn current_floor(&self) -> f32 {
        self.inner.current_floor()
    }

    fn candidate_floor(&self) -> f32 {
        self.inner.candidate_floor()
    }

    fn opportunistic(&mut self) {
        self.inner.opportunistic();
    }
}

/// Trial: rows the widened walk finds are tagged opportunistic.
fn tag_late() -> bool {
    static T: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *T.get_or_init(|| std::env::var("PROTOMOLT_TRIAL_SHARE_FIRST_TAG_LATE").is_ok())
}

fn hold_floor() -> bool {
    static H: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *H.get_or_init(|| std::env::var("PROTOMOLT_TRIAL_SHARE_FIRST_HOLD_FLOOR").is_ok())
}

