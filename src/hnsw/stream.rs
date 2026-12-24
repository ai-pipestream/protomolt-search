//! Streaming search: every allowed row a walk or an enumerate pass scores
//! exactly at or above the floor, emitted in batches under a control.

use std::ops::ControlFlow;

use crate::vector::{
    FilterRegime, FilterRegimeCounts, Mask, PartCounts, VectorError, VectorProvider,
    VectorSearchOptions, VectorStreamBatch, VectorStreamControl, VectorStreamEndReason,
    VectorStreamSummary,
};

use super::distance::{self, prefetch};
use super::graph::{self, with_scratch, Hook, Walk};
use super::plan::Plan;
use super::stream_hook::{LocalTop, StreamHook};
use super::{HnswIndex, EF_FLOOR, HNSW};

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
    /// directly. Returns whether the pass continues.
    fn stream_rows_chunk<L: graph::LinkCells + ?Sized>(
        view: &graph::View<'_, L>,
        slack_per_norm: f64,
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
        if hook.prefilter_floor().is_finite() {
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
                let inv = view.inv_norm[node as usize];
                let prefilter = hook.prefilter_floor();
                let keep = !(inv > 0.0 && inv.is_finite())
                    || !prefilter.is_finite()
                    || f64::from(simd_score)
                        + distance::kernel_row_slack(view.dim, slack_per_norm, inv)
                        >= f64::from(prefilter);
                if keep {
                    hook.scored(node, simd_score, view.row(node));
                }
            }
        } else {
            for &node in chunk {
                if hook.stopped {
                    return false;
                }
                *total += 1;
                hook.scored(node, 0.0, view.row(node));
            }
        }
        if hook.stopped {
            return false;
        }
        chunk.len() < STREAM_POLL_ROWS || hook.hop()
    }

    /// The enumerate regime of a stream: every allowed row `skip` does not
    /// name, in row order. When a finite prefilter floor is active (see
    /// [`StreamHook::prefilter_floor`]), chunks of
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
        let slack_per_norm = self.slack_per_norm(hook.query);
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
                            slack_per_norm,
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
                        slack_per_norm,
                        &cur[..cur_len],
                        &next[..next_len],
                        hook,
                        &mut total,
                    ))
                && next_len > 0
            {
                let _ = Self::stream_rows_chunk(
                    &view,
                    slack_per_norm,
                    &next[..next_len],
                    &[],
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
        let (_, stats, walk) = self.walk_plan(hook.query, ef, patience, plan, scratch, hook);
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
        plan: &Plan<'_>,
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
        PartCounts {
            total: 1,
            enumerated: u32::from(enumerated_part),
            walked: u32::from(!enumerated_part),
            ..Default::default()
        }
    }

    /// The streaming search of [`VectorProvider::search_streaming_controlled`].
    pub(super) fn stream_search(
        &self,
        queries: &[f32],
        options: VectorSearchOptions<'_>,
        sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Result<VectorStreamSummary, VectorError> {
        let query_count = self.check_queries(queries)?;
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
        let ef = depth.max(EF_FLOOR);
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
        let mut local_kth = None;
        let mut totals = StreamTotals::default();
        let mut stopped = false;
        let mut end_reason = VectorStreamEndReason::Unspecified;
        with_scratch(|scratch| {
            for (index, query) in queries.chunks_exact(self.dim).enumerate() {
                let local = local_top_k(&effective_options, query_count).map(LocalTop::new);
                let mut hook = StreamHook::new(
                    (index, query),
                    n2r,
                    (prune, &mut floor),
                    (local, options.top_rows.map(LocalTop::new)),
                    sink,
                    control,
                );
                let outcome = self.stream_query(ef, &plan, &mut hook, scratch, &mut totals);
                hook.flush();
                local_kth = hook.local.as_ref().and_then(LocalTop::kth);
                totals.enumerated_part |= outcome.enumerated_part;
                if outcome.budget_handoff {
                    totals.regimes.count_budget_handoff();
                } else if let Some(regime) = outcome.answered {
                    totals.regimes.count(regime);
                }
                totals.units += outcome.scored;
                totals.emitted += hook.emitted;
                // A stop past the last query's deterministic end cut only
                // opportunistic rows: every deterministic row was sent.
                let late_stop = hook.opportunistic && index + 1 == query_count;
                if !outcome.completed || (hook.stopped && !late_stop) {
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
        let parts = self.part_summary(query_count, !stopped, &plan, totals.enumerated_part);
        Ok(totals.into_summary(query_count, (!stopped, end_reason), parts, local_kth))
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
