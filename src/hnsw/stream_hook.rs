//! Batching, exact scalar rescoring, and mid-stream control hook for HNSW streaming search.

use std::cmp::Reverse;
use std::collections::BinaryHeap;

use crate::vector::{VectorStreamBatch, VectorStreamControl};

use super::graph::Hook;

/// Rows buffered before the sink is first called. Every batch sent doubles
/// the number, up to [`STREAM_BATCH_MOST_ROWS`]: the first ones tell the
/// coordinator early what scores to expect, and later ones cost it less.
const STREAM_BATCH_ROWS: usize = 64;
const STREAM_BATCH_MOST_ROWS: usize = 1024;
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

    pub(super) fn offer(&mut self, score: f32) {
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

/// Streaming walk hook: rescores with the scalar scorer every allowed row
/// that its traversal score does not prove out of use, buffers hits at or above the floor, emits batches ordered score descending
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
    top: ReaderTop,
    /// The most a traversal score can fall short of the scalar score.
    slack: f64,
    /// Rows to buffer before the next batch.
    batch_rows: usize,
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
    /// Trial: the best kernel scores this walk has seen, the clamp that
    /// caps how far the live floor may prune the walk, so a walk whose own
    /// best rows are still under the live floor keeps a frontier. `None`
    /// keeps the live floor out of the walk.
    pub(super) live_clamp: Option<LocalTop>,
    /// Trial: walk this narrower beam first, publish, then widen.
    pub(super) share_first_ef: Option<usize>,
}

/// The best rows the reader of a stream can keep.
enum ReaderTop {
    /// The reader does not say how many it keeps.
    Unsaid,
    /// As many as the local top counts, which holds the same rows.
    Local,
    Own(LocalTop),
}

impl<'a> StreamHook<'a> {
    /// Trial: let the live floor prune the walk, capped by the `clamp`-th
    /// best kernel score the walk has seen.
    pub(super) fn with_live_clamp(mut self, clamp: usize) -> Self {
        self.live_clamp = Some(LocalTop::new(clamp.max(1)));
        self
    }

    /// The hook of query `query_index` of a stream, with nothing buffered.
    pub(super) fn new(
        (query_index, query): (usize, &'a [f32]),
        node_to_row: Option<&'a [u32]>,
        (prune, floor): (f32, &'a mut f32),
        (local_k, top_rows): (Option<usize>, Option<usize>),
        slack: f64,
        sink: &'a mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        control: &'a mut dyn FnMut() -> VectorStreamControl,
    ) -> Self {
        Self {
            query_index,
            query,
            node_to_row,
            prune,
            floor,
            local: local_k.map(LocalTop::new),
            top: match top_rows {
                None => ReaderTop::Unsaid,
                rows if rows == local_k => ReaderTop::Local,
                Some(rows) => ReaderTop::Own(LocalTop::new(rows)),
            },
            slack,
            batch_rows: STREAM_BATCH_ROWS,
            hops: 0,
            flushed_once: false,
            scores: Vec::with_capacity(STREAM_BATCH_ROWS),
            slots: Vec::with_capacity(STREAM_BATCH_ROWS),
            sink,
            control,
            stopped: false,
            emitted: 0,
            opportunistic: false,
            live_clamp: None,
            share_first_ef: None,
        }
    }

    /// The floor a row must meet to leave: the live floor or the prune
    /// floor, whichever is higher.
    pub(super) fn emit_floor(&self) -> f32 {
        self.floor.max(self.prune)
    }

    /// The score of the last row the reader can keep so far, once there are
    /// that many. Opportunistic rows are not counted among them.
    fn reader_kth(&self) -> Option<f32> {
        match &self.top {
            _ if self.opportunistic => None,
            ReaderTop::Unsaid => None,
            ReaderTop::Local => self.local.as_ref().and_then(LocalTop::kth),
            ReaderTop::Own(top) => top.kth(),
        }
    }

    /// The lowest score that is still of use: a row under it neither leaves
    /// nor enters the local top, so it needs no scalar score.
    pub(super) fn useful_floor(&self) -> f32 {
        let leaves = self
            .reader_kth()
            .map_or(self.emit_floor(), |kth| kth.max(self.emit_floor()));
        match &self.local {
            Some(local) if !self.opportunistic => {
                let enters = local.kth().unwrap_or(f32::NEG_INFINITY);
                self.prune.max(enters.min(leaves))
            }
            _ => leaves,
        }
    }

    /// Whether the traversal score of a row proves its scalar score under
    /// [`Self::useful_floor`].
    #[inline]
    fn proven_useless(&self, traversal_score: f32) -> bool {
        traversal_score.is_finite()
            && f64::from(traversal_score) + self.slack < f64::from(self.useful_floor())
    }

    /// Whether a row of this score still leaves. An opportunistic row is
    /// held to the floors alone.
    fn leaves(&self, score: f32) -> bool {
        score >= self.emit_floor() && self.reader_kth().is_none_or(|kth| score >= kth)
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
        self.batch_rows = (2 * self.batch_rows).min(STREAM_BATCH_MOST_ROWS);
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
        if let Some(clamp) = self.live_clamp.as_mut() {
            clamp.offer(traversal_score);
        }
        if self.stopped || self.proven_useless(traversal_score) {
            return;
        }
        let score = crate::exact_vectors::dot(row, self.query);
        if score < self.prune {
            return;
        }
        if !self.opportunistic {
            if let Some(local) = &mut self.local {
                local.offer(score);
            }
            if let ReaderTop::Own(top) = &mut self.top {
                top.offer(score);
            }
        }
        if self.leaves(score) {
            let ext_row = self.node_to_row.map_or(node, |m| m[node as usize]);
            self.scores.push(score);
            self.slots.push(i64::from(ext_row));
            if self.scores.len() >= self.batch_rows {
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
