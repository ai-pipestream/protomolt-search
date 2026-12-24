//! Batching, exact scalar rescoring, and mid-stream control hook for HNSW streaming search.

use std::cmp::Reverse;
use std::collections::BinaryHeap;

use crate::vector::{VectorStreamBatch, VectorStreamControl};

use super::distance::kernel_row_slack;
use super::graph::Hook;

/// Streaming emission batch: rows scored before the sink is called.
const STREAM_BATCH_ROWS: usize = 64;
/// Hops before `StreamHook` emits its early first-flush batch so the
/// coordinator establishes a global floor without waiting for 64 rows.
const STREAM_FIRST_FLUSH_HOPS: usize = 2;
/// Minimum buffered rows required for the early first-flush after
/// [`STREAM_FIRST_FLUSH_HOPS`] layer-0 hops.
const STREAM_FIRST_FLUSH_ROWS: usize = 8;

/// An exact score ordered by `f32::total_cmp`, for the local top heap.
#[derive(Clone, Copy, PartialEq)]
struct Exact(f32);

impl Eq for Exact {}

impl PartialOrd for Exact {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Exact {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

/// The best `k` exact scores a stream scored at or above its prune floor,
/// whatever the live floor let out: the local `k`-th that may steer the
/// shard's later segments, which must not depend on floor timing.
pub(super) struct LocalTop {
    k: usize,
    best: BinaryHeap<Reverse<Exact>>,
}

impl LocalTop {
    pub(super) fn new(k: usize) -> Self {
        Self {
            k,
            best: BinaryHeap::with_capacity(k + 1),
        }
    }

    fn offer(&mut self, score: f32) {
        if self.kth().is_some_and(|kth| score <= kth) {
            return;
        }
        self.best.push(Reverse(Exact(score)));
        if self.best.len() > self.k {
            self.best.pop();
        }
    }

    /// The `k`-th best score, once `k` rows were offered.
    pub(super) fn kth(&self) -> Option<f32> {
        (self.k > 0 && self.best.len() == self.k)
            .then(|| self.best.peek().map(|Reverse(Exact(s))| *s))
            .flatten()
    }
}

/// Streaming walk hook: rescores every allowed row with the scalar scorer,
/// buffers hits at or above the floor, emits batches ordered score descending
/// then row ascending, polls `control` after each expansion, and applies
/// raised floors or stop decisions.
///
/// Two floors: `prune` is fixed for the stream and is the only floor the
/// walk and its patience read, so the rows a walk reaches never depend on
/// when a live floor arrived; `floor` is the live emission floor that
/// `RaiseFloor` raises, which only filters what leaves. So does `top`: a row
/// under the best `top_rows` scored so far can no longer be one of them.
pub(super) struct StreamHook<'a> {
    pub(super) query_index: usize,
    pub(super) query: &'a [f32],
    pub(super) node_to_row: Option<&'a [u32]>,
    pub(super) prune: f32,
    pub(super) floor: &'a mut f32,
    pub(super) local: Option<LocalTop>,
    /// The best rows the reader can keep, where it says how many.
    pub(super) top: Option<LocalTop>,
    pub(super) hops: usize,
    pub(super) flushed_once: bool,
    pub(super) scores: Vec<f32>,
    pub(super) slots: Vec<i64>,
    pub(super) sink: &'a mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
    pub(super) control: &'a mut dyn FnMut() -> VectorStreamControl,
    pub(super) stopped: bool,
    pub(super) emitted: usize,
    /// The walk went past its deterministic end: every row from here on is
    /// opportunistic.
    pub(super) opportunistic: bool,
    /// What proves a walk-scored row below a floor from its kernel score:
    /// the rows' reciprocal norms, the dimension and the query's slack per
    /// norm. A row proven below [`StreamHook::needed_floor`] is never
    /// rescored by the scalar scorer.
    pub(super) bound: Option<KernelBound<'a>>,
    /// Trial: the best kernel scores this walk has seen, the clamp that
    /// caps how far the live floor may prune the walk, so a walk whose own
    /// best rows are still under the live floor keeps a frontier. `None`
    /// keeps the live floor out of the walk.
    pub(super) live_clamp: Option<LocalTop>,
    /// Trial: walk this narrower beam first, publish, then widen.
    pub(super) share_first_ef: Option<usize>,
}

/// The conservative kernel-to-scalar error bound of one query over one
/// index's rows (`distance::kernel_row_slack`).
#[derive(Clone, Copy)]
pub(super) struct KernelBound<'a> {
    pub(super) inv_norm: &'a [f32],
    pub(super) dim: usize,
    pub(super) slack_per_norm: f64,
}

impl KernelBound<'_> {
    /// True when the exact score of `node` is provably below `floor`.
    #[inline]
    fn below(&self, node: u32, kernel_score: f32, floor: f32) -> bool {
        if !floor.is_finite() {
            return false;
        }
        let inv = self.inv_norm[node as usize];
        if !(inv > 0.0 && inv.is_finite()) {
            return false;
        }
        f64::from(kernel_score) + kernel_row_slack(self.dim, self.slack_per_norm, inv)
            < f64::from(floor)
    }
}

impl<'a> StreamHook<'a> {
    /// The hook of query `query_index` of a stream, with nothing buffered.
    pub(super) fn new(
        (query_index, query): (usize, &'a [f32]),
        node_to_row: Option<&'a [u32]>,
        (prune, floor): (f32, &'a mut f32),
        (local, top): (Option<LocalTop>, Option<LocalTop>),
        sink: &'a mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        control: &'a mut dyn FnMut() -> VectorStreamControl,
    ) -> Self {
        Self {
            query_index,
            query,
            node_to_row,
            prune,
            floor,
            local,
            top,
            hops: 0,
            flushed_once: false,
            scores: Vec::with_capacity(STREAM_BATCH_ROWS),
            slots: Vec::with_capacity(STREAM_BATCH_ROWS),
            sink,
            control,
            stopped: false,
            emitted: 0,
            opportunistic: false,
            bound: None,
            live_clamp: None,
            share_first_ef: None,
        }
    }

    /// Trial: let the live floor prune the walk, capped by the
    /// `clamp`-th best kernel score seen.
    pub(super) fn with_live_clamp(mut self, clamp: usize) -> Self {
        self.live_clamp = Some(LocalTop::new(clamp.max(1)));
        self
    }

    /// Prove rows below the floors from their kernel scores with `bound`.
    pub(super) fn with_bound(mut self, bound: KernelBound<'a>) -> Self {
        self.bound = Some(bound);
        self
    }

    /// The lowest exact score a row may have and still be used: it must
    /// reach the prune floor, and then either leave (the live floor) or
    /// enter the local top (above its `k`-th once that is full). A row
    /// under this needs no exact score.
    pub(super) fn needed_floor(&self) -> f32 {
        let kth = |t: &Option<LocalTop>| {
            t.as_ref()
                .filter(|_| !self.opportunistic)
                .map(|t| t.kth().unwrap_or(f32::NEG_INFINITY))
        };
        let local = kth(&self.local).unwrap_or(f32::INFINITY);
        let leave = self.floor.max(kth(&self.top).unwrap_or(f32::NEG_INFINITY));
        self.prune.max(local.min(leave))
    }

    /// The floor a row must meet to leave: the live floor or the prune
    /// floor, whichever is higher.
    pub(super) fn emit_floor(&self) -> f32 {
        self.floor.max(self.prune)
    }

    /// The floor an enumerate pass may skip rows below without scoring
    /// them exactly: the emission floor, unless the local top is tracked,
    /// which needs every row at or above the prune floor.
    pub(super) fn prefilter_floor(&self) -> f32 {
        self.needed_floor()
    }

    /// Whether a row of this score still leaves. An opportunistic row is
    /// held to the floors alone.
    fn leaves(&self, score: f32) -> bool {
        let kth = self.top.as_ref().filter(|_| !self.opportunistic);
        let kth = kth.and_then(LocalTop::kth);
        score >= self.emit_floor() && kth.is_none_or(|kth| score >= kth)
    }

    pub(super) fn apply(&mut self, decision: VectorStreamControl) {
        match decision {
            VectorStreamControl::Continue => {}
            VectorStreamControl::RaiseFloor(raised) => {
                if raised > *self.floor {
                    *self.floor = raised;
                }
            }
            VectorStreamControl::Stop => self.stopped = true,
        }
    }

    pub(super) fn flush(&mut self) {
        if self.scores.is_empty() || self.stopped {
            self.scores.clear();
            self.slots.clear();
            return;
        }
        let mut kept = 0;
        for i in 0..self.scores.len() {
            if self.leaves(self.scores[i]) {
                self.scores[kept] = self.scores[i];
                self.slots[kept] = self.slots[i];
                kept += 1;
            }
        }
        self.scores.truncate(kept);
        self.slots.truncate(kept);
        if kept == 0 {
            return;
        }
        let mut order: Vec<usize> = (0..kept).collect();
        order.sort_by(|&a, &b| {
            self.scores[b]
                .total_cmp(&self.scores[a])
                .then(self.slots[a].cmp(&self.slots[b]))
        });
        self.scores = order.iter().map(|&i| self.scores[i]).collect();
        self.slots = order.iter().map(|&i| self.slots[i]).collect();
        self.flushed_once = true;
        self.emitted += kept;
        let decision = (self.sink)(&VectorStreamBatch {
            query_index: self.query_index,
            block_base: 0,
            scores: &self.scores,
            slots: &self.slots,
            opportunistic: self.opportunistic,
        });
        self.scores.clear();
        self.slots.clear();
        self.apply(decision);
    }
}

impl Hook for StreamHook<'_> {
    #[inline]
    fn scored(&mut self, node: u32, traversal_score: f32, row: &[f32]) {
        if self.stopped {
            return;
        }
        if let Some(clamp) = self.live_clamp.as_mut() {
            clamp.offer(traversal_score);
        }
        if let Some(bound) = &self.bound {
            if bound.below(node, traversal_score, self.needed_floor()) {
                return;
            }
        }
        let score = crate::exact_vectors::dot(row, self.query);
        if score < self.prune {
            return;
        }
        if !self.opportunistic {
            let tracked = [self.local.as_mut(), self.top.as_mut()];
            tracked.into_iter().flatten().for_each(|t| t.offer(score));
        }
        if self.leaves(score) {
            let ext_row = self.node_to_row.map_or(node, |m| m[node as usize]);
            self.scores.push(score);
            self.slots.push(i64::from(ext_row));
            if self.scores.len() >= STREAM_BATCH_ROWS {
                self.flush();
            }
        }
    }

    fn hop(&mut self) -> bool {
        self.hops += 1;
        if !self.stopped {
            let decision = (self.control)();
            self.apply(decision);
        }
        if !self.stopped
            && !self.flushed_once
            && self.hops >= STREAM_FIRST_FLUSH_HOPS
            && self.scores.len() >= STREAM_FIRST_FLUSH_ROWS
        {
            self.flush();
        }
        !self.stopped
    }

    #[inline]
    fn current_floor(&self) -> f32 {
        match self.live_clamp.as_ref().and_then(LocalTop::kth) {
            Some(clamp) => self.prune.max(self.floor.min(clamp)),
            None => self.prune,
        }
    }

    /// An opportunistic walk keeps candidates down to the lower of the
    /// prune floor and the live floor, so a later live floor narrows only
    /// the rows past the deterministic end.
    #[inline]
    fn candidate_floor(&self) -> f32 {
        self.prune.min(*self.floor)
    }

    /// Send the deterministic rows held so far, then tag every later batch.
    fn opportunistic(&mut self) {
        self.flush();
        self.opportunistic = true;
    }
}
