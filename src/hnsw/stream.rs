//! Streaming search: every allowed row a walk or an enumerate pass scores
//! exactly at or above the floor, emitted in batches under a control.

use std::ops::ControlFlow;

use crate::vector::{
    FilterRegime, FilterRegimeCounts, Mask, PartCounts, VectorError, VectorProvider,
    VectorSearchOptions, VectorStreamBatch, VectorStreamControl, VectorStreamEndReason,
    VectorStreamSummary,
};

use super::distance::prefetch;
use super::graph::{self, with_scratch, FirstPart, Hook, Walk};
use super::plan::Plan;
use super::stream_hook::{LiveClamp, StreamHook};
use super::{HnswIndex, HNSW};
use pausing::Pausing;
pub(crate) use pausing::{PausedQuery, Resumed};
use share_first::{share_first_ef, share_first_margin};

mod cap_margin;
pub(super) use cap_margin::CapClamp;
mod pausing;
mod share_first;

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
    /// How often the walk doubled its beam.
    doublings: u32,
    /// How often the walk set out again from the graph's entry.
    restarts: u32,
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
            doublings: 0,
            restarts: 0,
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
    doublings: u32,
    restarts: u32,
}

impl StreamTotals {
    /// Count one query's outcome and the rows its hook emitted.
    fn absorb(&mut self, outcome: &QueryOutcome, emitted: usize) {
        self.enumerated_part |= outcome.enumerated_part;
        self.doublings = self.doublings.max(outcome.doublings);
        self.restarts = self.restarts.saturating_add(outcome.restarts);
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
            rows_scanned: 0,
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
        chunk: &mut [u32],
        ahead: &[u32],
        first_part: &mut FirstPart<'_>,
        hook: &mut StreamHook<'_>,
        total: &mut usize,
    ) -> bool {
        let lines = view.kernel.prefetch_lines(view.dim);
        let batch = view.kernel.batch_width();
        let lines_ahead = first_part.prefetch_lines(view);
        for &node in &ahead[..ahead.len().min(batch)] {
            prefetch(view.row(node), lines_ahead);
        }
        let rows = chunk.len();
        let floor = hook.useful_floor();
        if floor.is_finite() {
            let possible = first_part.keep_possible(view, chunk, Some(f64::from(floor)));
            // The rows ruled out were scored too, as far as that took.
            *total += rows - possible;
            let chunk = &chunk[..possible];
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
            for &node in &*chunk {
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
        rows < STREAM_POLL_ROWS || hook.hop()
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
        let mut first_part = FirstPart::new(hook.query, self.slack_per_norm(hook.query));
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
                            &mut cur[..cur_len],
                            &next[..next_len],
                            &mut first_part,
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
                        &mut cur[..cur_len],
                        &next[..next_len],
                        &mut first_part,
                        hook,
                        &mut total,
                    ))
                && next_len > 0
            {
                let _ = Self::stream_rows_chunk(
                    &view,
                    &mut next[..next_len],
                    &[],
                    &mut first_part,
                    hook,
                    &mut total,
                );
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
            Some(ef1) => self.share_first_walk((ef1, ef), plan, hook, scratch),
            None => self.walk_plan(hook.query, ef, patience, plan, scratch, hook),
        };
        QueryOutcome {
            doublings: stats.doublings,
            restarts: stats.restarts,
            ..self.walk_outcome((walk, stats.scored as usize), plan, hook, scratch, totals)
        }
    }

    /// How a query whose walk ended as `walk` after scoring `walked` rows
    /// was answered: a filtered walk that came out far, short or over
    /// budget hands its rows to the enumerate regime.
    fn walk_outcome(
        &self,
        (walk, walked): (Walk, usize),
        plan: &Plan<'_>,
        hook: &mut StreamHook<'_>,
        scratch: &mut graph::Scratch,
        totals: &mut StreamTotals,
    ) -> QueryOutcome {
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
                    doublings: 0,
                    restarts: 0,
                }
            }
        }
    }

    pub(super) fn part_summary(
        &self,
        query_count: usize,
        completed: bool,
        (plan, ef, doublings, entry_restarts): (&Plan<'_>, usize, u32, u32),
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
                entry_restarts,
                ..Default::default()
            };
        }
        let (widest_beam, beam_doublings) = if enumerated_part {
            (0, 0)
        } else {
            (ef.saturating_mul(1 << doublings), doublings)
        };
        PartCounts {
            total: 1,
            enumerated: u32::from(enumerated_part),
            walked: u32::from(!enumerated_part),
            widest_beam: u32::try_from(widest_beam).unwrap_or(u32::MAX),
            beam_doublings,
            entry_restarts,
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
        let mut deferred = DeferredWalks::default();
        let summary = self.stream_walks(queries, options, &mut deferred, sink, control)?;
        Ok((summary, deferred))
    }

    /// [`Self::stream_deferred`], leaving what the walks set aside in
    /// `aside`, which also says whether an unsettled walk pauses.
    fn stream_walks(
        &self,
        queries: &[f32],
        options: VectorSearchOptions<'_>,
        aside: &mut DeferredWalks,
        sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Result<VectorStreamSummary, VectorError> {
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
            settle: options.candidate_depth.map(|depth| aside.settle(depth)),
            ..self.stream_plan(ef, &effective_options, aside)?
        };
        let n2r = self.node_to_row_slice();
        let prune = effective_options.prune_floor.unwrap_or(f32::NEG_INFINITY);
        let mut floor = effective_options.minimum_score.unwrap_or(f32::NEG_INFINITY);
        let mut local_kth = None;
        let mut totals = StreamTotals::default();
        let mut stopped = false;
        let mut end_reason = VectorStreamEndReason::Unspecified;
        with_scratch(|scratch| {
            for (index, query) in queries.chunks_exact(self.dim).enumerate() {
                let floor_k = local_top_k(&effective_options, query_count);
                let local_k = floor_k.or(aside.reported());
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
                let hook = match clamp {
                    Some(clamp) => hook.with_live_clamp(clamp),
                    None => hook,
                };
                let mut hook = match cap_margin::cap_clamp(&effective_options, ef) {
                    Some(clamp) => hook.with_cap_clamp(clamp),
                    None => hook,
                };
                hook.share_first_ef = share_first;
                let outcome = self.stream_query(ef, &plan, &mut hook, scratch, &mut totals);
                aside.take(scratch, &mut hook);
                hook.flush();
                local_kth = floor_k.and_then(|_| hook.local_kth());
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
        let parts = self.part_summary(
            query_count,
            !stopped,
            (&plan, ef, totals.doublings, totals.restarts),
            totals.enumerated_part,
        );
        Ok(totals.into_summary(query_count, (!stopped, end_reason), parts, local_kth))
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
    /// Set when an unsettled walk pauses instead of widening at once.
    pausing: Option<Pausing>,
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
    // A first beam that goes on under the shared bar keeps no local floor.
    options
        .floor_prune
        .filter(|spec| spec.enabled && spec.floor_k > 0 && query_count == 1)
        .filter(|_| options.deepen_to.is_none())
        .map(|spec| spec.floor_k)
}
