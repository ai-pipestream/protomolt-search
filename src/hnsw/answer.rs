//! Answering one query under a plan: the walk, the enumerate regime, the
//! handoffs between them, and the scalar rescoring of everything reported.

use crate::exact_vectors::RowBatches;
use crate::vector::{
    first_invalid_coordinate, FilterRegime, Mask, VectorError, VectorProvider, VectorSearchOptions,
};

use super::graph::{self, with_scratch, FloorHook, Hook, Patience, Scored, Walk};
use super::plan::Plan;
use super::{distance, Answer, HnswIndex, RowSource, SearchStats, EF_FLOOR};

/// The floors of one unary search: `prune`, the deterministic floor the
/// walk and its patience may read; `keep`, the floor a returned row meets,
/// which may also carry a live floor; and `candidate`, the lower of the
/// two inputs, down to which an opportunistic walk keeps candidates.
#[derive(Clone, Copy)]
pub(super) struct Floors {
    pub(super) prune: f32,
    pub(super) keep: f32,
    pub(super) candidate: f32,
}

impl Floors {
    pub(super) fn of(options: &VectorSearchOptions<'_>) -> Self {
        let prune = options.prune_floor.unwrap_or(f32::NEG_INFINITY);
        let live = options.minimum_score.unwrap_or(f32::NEG_INFINITY);
        Self {
            prune,
            keep: options.result_floor().unwrap_or(f32::NEG_INFINITY),
            candidate: prune.min(live),
        }
    }
}

/// Reported `(row, score)` pairs, best first.
type Rows = Vec<(u32, f32)>;

/// One query's answer: the deterministic top `k`, the opportunistic rows a
/// walk found past its deterministic end (empty unless it went past it),
/// and how it was answered.
pub(super) struct Answered {
    pub(super) hits: Vec<(u32, f32)>,
    pub(super) opportunistic: Vec<(u32, f32)>,
    pub(super) answer: Answer,
}

impl Answered {
    fn deterministic(hits: Vec<(u32, f32)>, answer: Answer) -> Self {
        Self {
            hits,
            opportunistic: Vec::new(),
            answer,
        }
    }
}

impl HnswIndex {
    /// Rescore `hits` with the scalar scorer and report them ([`Self::ranked`]).
    pub(super) fn report(
        hits: &[Scored],
        query: &[f32],
        rows: &dyn RowSource,
        floor: f32,
        k: usize,
        node_to_row: Option<&[u32]>,
    ) -> Rows {
        Self::ranked(Self::rescored(hits, query, rows, node_to_row), floor, k)
    }

    /// The scalar scores of `hits`, in their order, with internal nodes
    /// mapped back to external row IDs when a seal-time node map is present.
    fn rescored(
        hits: &[Scored],
        query: &[f32],
        rows: &dyn RowSource,
        node_to_row: Option<&[u32]>,
    ) -> Rows {
        let mut exact: Rows = hits
            .iter()
            .map(|h| (node_to_row.map_or(h.node, |m| m[h.node as usize]), 0.0))
            .collect();
        let mut batches = RowBatches::new(query);
        for (at, h) in hits.iter().enumerate() {
            batches.push(at, rows.row(h.node), |at, score| exact[at].1 = score);
        }
        batches.finish(|at, score| exact[at].1 = score);
        exact
    }

    /// The best `k` of `exact` at or above the floor, score descending then
    /// row ascending. This is the only path a unary result takes out of the
    /// provider.
    fn ranked(mut exact: Rows, floor: f32, k: usize) -> Rows {
        exact.retain(|(_, score)| *score >= floor);
        exact.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
        exact.truncate(k);
        exact
    }

    /// Drop from `spare`, the results of a walk past the `k` whose scalar
    /// scores are `best`, every row that provably scores below all of those:
    /// it is not among the top `k`. A beam is wider than `k`, and after a
    /// widening many times as wide, so these are often most of its rows.
    pub(super) fn keep_contenders(
        &self,
        query: &[f32],
        best: &[(u32, f32)],
        spare: &mut Vec<Scored>,
    ) {
        let least = best.iter().map(|hit| hit.1).fold(f32::INFINITY, f32::min);
        let slack_per_norm = self.slack_per_norm(query);
        with_view!(self, |view| spare.retain(|row| !view.below_floor(
            row.node,
            row.score,
            least,
            slack_per_norm
        )));
    }

    pub(super) fn check_queries(&self, queries: &[f32]) -> Result<usize, VectorError> {
        if !queries.len().is_multiple_of(self.dim) {
            return Err(VectorError::new(format!(
                "{} query values do not form rows of dimension {}",
                queries.len(),
                self.dim
            )));
        }
        if let Some((row, coord, value)) = first_invalid_coordinate(queries, self.dim) {
            return Err(VectorError::new(format!(
                "query {row} coordinate {coord} is invalid: {value}"
            )));
        }
        Ok(queries.len() / self.dim)
    }

    pub(super) fn slack_per_norm(&self, query: &[f32]) -> f64 {
        distance::kernel_dot_slack_per_norm(self.dim, query)
    }

    /// The enumerate regime: the exact top `k` of the allowed rows at or
    /// above the floor. Every allowed row is scored with the traversal
    /// kernel, and the scalar scorer settles the rows the kernel cannot
    /// rule out (`graph::View::enumerate`).
    pub(super) fn enumerate(
        &self,
        query: &[f32],
        k: usize,
        allow: Mask<'_>,
        floor: f32,
    ) -> (Vec<(u32, f32)>, SearchStats) {
        self.enumerate_skipping(query, k, allow, floor, &[], |_| false)
    }

    pub(super) fn enumerate_skipping(
        &self,
        query: &[f32],
        k: usize,
        allow: Mask<'_>,
        floor: f32,
        already_scored: &[Scored],
        skip: impl Fn(u32) -> bool,
    ) -> (Vec<(u32, f32)>, SearchStats) {
        let slack_per_norm = self.slack_per_norm(query);
        let mut survivors = Vec::new();
        let scored = with_view!(self, |view| view.enumerate_skipping(
            graph::EnumerateQuery {
                q: query,
                allow,
                k,
                floor,
                slack_per_norm,
                already_scored,
            },
            skip,
            &mut survivors
        ));
        let stats = SearchStats {
            scored,
            ..SearchStats::default()
        };
        let n2r = self.node_to_row_slice();
        let hits =
            self.with_row_source(|rows| Self::report(&survivors, query, rows, floor, k, n2r));
        (hits, stats)
    }

    /// Walk the graph for `query` at beam `ef` as `plan` steers it,
    /// reporting to `hook`.
    pub(super) fn walk_plan<H: Hook>(
        &self,
        query: &[f32],
        ef: usize,
        patience: Patience,
        plan: &Plan<'_>,
        scratch: &mut graph::Scratch,
        hook: &mut H,
    ) -> (Vec<Scored>, SearchStats, Walk) {
        let floor_prune = plan.floor_prune(if plan.floor_prune_gate.is_some() {
            self.slack_per_norm(query)
        } else {
            0.0
        });
        let steering = graph::Steering {
            filter: plan.filter(),
            patience,
            floor_prune,
            settle: plan.settle.filter(|_| !patience.enabled()),
        };
        with_view!(self, |view| view.walk(query, ef, steering, scratch, hook))
    }

    /// Widen the unfiltered walk of `query` that just stopped at `from` on
    /// `scratch` to a beam of `ef`, reporting to `hook`.
    pub(super) fn widen_plan<H: Hook>(
        &self,
        query: &[f32],
        ef: usize,
        plan: &Plan<'_>,
        from: graph::Frontier<'_>,
        scratch: &mut graph::Scratch,
        hook: &mut H,
    ) -> (Vec<Scored>, Walk) {
        let floor_prune = plan.floor_prune(if plan.floor_prune_gate.is_some() {
            self.slack_per_norm(query)
        } else {
            0.0
        });
        let steering = graph::Steering {
            filter: plan.filter(),
            patience: plan.patience(ef),
            floor_prune,
            settle: None,
        };
        with_view!(self, |view| view
            .widen_walk(query, ef, steering, from, scratch, hook))
    }

    /// Take up the opportunistic phase of a walk of `query` under `plan`
    /// that suspended it, reporting to `hook`: the phase's work.
    pub(super) fn resume_plan<H: Hook>(
        &self,
        query: &[f32],
        ef: usize,
        plan: &Plan<'_>,
        suspended: graph::Suspended,
        scratch: &mut graph::Scratch,
        hook: &mut H,
    ) -> SearchStats {
        let floor_prune = plan.floor_prune(if plan.floor_prune_gate.is_some() {
            self.slack_per_norm(query)
        } else {
            0.0
        });
        let steering = graph::Steering {
            filter: plan.filter(),
            patience: plan.patience(ef),
            floor_prune,
            settle: None,
        };
        let (stats, _) = with_view!(self, |view| view
            .resume_walk(query, ef, steering, suspended, scratch, hook));
        stats
    }

    /// Go on with a paused walk, reporting to `hook`.
    pub(super) fn go_on_plan<H: Hook>(
        &self,
        query: &[f32],
        ef: usize,
        plan: &Plan<'_>,
        paused: graph::PausedWalk,
        scratch: &mut graph::Scratch,
        hook: &mut H,
    ) -> SearchStats {
        let floor_prune = plan.floor_prune(if plan.floor_prune_gate.is_some() {
            self.slack_per_norm(query)
        } else {
            0.0
        });
        let steering = graph::Steering {
            filter: plan.filter(),
            patience: plan.patience(ef),
            floor_prune,
            settle: plan.settle,
        };
        let (stats, _) = with_view!(self, |view| view
            .go_on_walk(query, steering, paused, scratch, hook));
        stats
    }

    /// One query under a plan: up to `k` `(row, score)` best first, the
    /// opportunistic rows past them, and how it was answered.
    pub(super) fn answer(
        &self,
        query: &[f32],
        k: usize,
        ef: usize,
        floors: Floors,
        plan: &Plan<'_>,
        scratch: &mut graph::Scratch,
    ) -> Answered {
        let floor = floors.keep;
        if !self.is_graph_linked() {
            let allow = plan.allow.unwrap_or(Mask::All(self.len()));
            let (hits, stats) = self.enumerate(query, k, allow, floor);
            let answer = Answer {
                tail_enumerated_rows: stats.scored,
                enumerated_part: true,
                ..Answer::of(plan.regime.map(|_| FilterRegime::Enumerate), stats)
            };
            return Answered::deterministic(hits, answer);
        }
        if let (Some(FilterRegime::Enumerate), Some(allow)) = (plan.regime, plan.allow) {
            let (hits, stats) = self.enumerate(query, k, allow, floor);
            return Answered::deterministic(hits, Answer::of(plan.regime, stats));
        }
        let patience = plan.patience(k);
        let mut hook = FloorHook {
            prune: floors.prune,
            candidate: floors.candidate,
        };
        let (hits, mut stats, walk) = self.walk_plan(query, ef, patience, plan, scratch, &mut hook);
        match (walk, plan.allow) {
            (Walk::Far, Some(allow)) => {
                // The graph cannot serve this mask from where the query lands:
                // the answer is the exact top k of the mask.
                let (hits, exact) = self.enumerate(query, k, allow, floor);
                stats.scored += exact.scored;
                let answer = Answer::of(Some(FilterRegime::Enumerate), stats);
                return Answered::deterministic(hits, answer);
            }
            (Walk::Short | Walk::Budget, Some(allow)) => {
                // Keep the allowed rows the walk already scored and score
                // only the remaining allowed rows in mask order.
                let already_scored = scratch.scored_allowed();
                let (hits, exact) =
                    self.enumerate_skipping(query, k, allow, floor, already_scored, |row| {
                        scratch.seen(row)
                    });
                stats.scored += exact.scored;
                let answer = Answer {
                    budget_handoff: walk == Walk::Budget,
                    ..Answer::of(Some(FilterRegime::Enumerate), stats)
                };
                return Answered::deterministic(hits, answer);
            }
            _ => {}
        }
        let (hits, opportunistic) = self.report_walk(hits, query, floor, k, scratch);
        let regime = if scratch.walked_plain() {
            Some(FilterRegime::Plain)
        } else {
            plan.regime
        };
        let answer = Answer {
            patience_stopped: walk == Walk::Patience,
            floor_pruned: walk == Walk::FloorPruned,
            ..Answer::of(regime, stats)
        };
        Answered {
            hits,
            opportunistic,
            answer,
        }
    }

    /// Report the top `k` of a walk's `results`, best first, and, apart from them, every allowed
    /// row it scored past its deterministic end (none of them among its
    /// results), at the same floor.
    fn report_walk(
        &self,
        mut results: Vec<Scored>,
        query: &[f32],
        floor: f32,
        k: usize,
        scratch: &mut graph::Scratch,
    ) -> (Rows, Rows) {
        let n2r = self.node_to_row_slice();
        let late = scratch.late.as_deref().unwrap_or_default();
        let mut spare = results.split_off(k.min(results.len()));
        self.with_row_source(|rows| {
            let mut exact = Self::rescored(&results, query, rows, n2r);
            if !spare.is_empty() {
                self.keep_contenders(query, &exact, &mut spare);
                exact.extend(Self::rescored(&spare, query, rows, n2r));
            }
            (
                Self::ranked(exact, floor, k),
                Self::report(late, query, rows, floor, late.len(), n2r),
            )
        })
    }

    /// One query at an explicit beam: up to `k` `(row, score)` best first
    /// among the allowed rows at or above the floor, with the regime that
    /// answered and its work. The beam is `max(beam, k, EF_FLOOR)`.
    pub fn search_with_stats(
        &self,
        query: &[f32],
        k: usize,
        beam: usize,
        options: VectorSearchOptions<'_>,
    ) -> Result<(Vec<(u32, f32)>, Answer), VectorError> {
        if self.check_queries(query)? != 1 {
            return Err(VectorError::new(
                "search_with_stats takes exactly one query",
            ));
        }
        let ef = beam.max(k).max(EF_FLOOR);
        let node_bits = self.node_allow_bits(options.allow)?;
        let effective_options = match &node_bits {
            Some(bits) => VectorSearchOptions {
                allow: Some(Mask::Bits(bits)),
                ..options
            },
            None => options,
        };
        if options.opportunistic_hops.is_some() {
            return Err(VectorError::new(
                "search_with_stats returns no opportunistic rows: search instead",
            ));
        }
        let plan = self.plan(ef, &effective_options)?;
        let floors = Floors::of(&effective_options);
        Ok(with_scratch(|scratch| {
            let answered = self.answer(query, k, ef, floors, &plan, scratch);
            (answered.hits, answered.answer)
        }))
    }
}
