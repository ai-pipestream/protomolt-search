//! Batching, exact scalar rescoring, and mid-stream control hook for HNSW streaming search.

use crate::vector::{VectorStreamBatch, VectorStreamControl};

use super::counters;
use super::graph::{Hook, Key, Scored};
use super::stream::CapClamp;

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

/// The best `k` exact scores a stream scored at or above its prune floor,
/// whatever the live floor let out: the local `k`-th that may steer the
/// shard's later segments, which must not depend on floor timing.
///
/// Scores are appended, and one selection parts the best from the rest once
/// an eighth of `k` came in, a few steps for each score where a heap takes
/// about the logarithm of `k`. Until then [`Self::bound`] lags a little.
pub(super) struct LocalTop {
    k: usize,
    /// The best `k` at the last selection, then the scores since.
    best: Vec<f32>,
    /// The `k`-th best at the last selection.
    bound: Option<f32>,
}

impl LocalTop {
    pub(super) fn new(k: usize) -> Self {
        Self {
            k,
            best: Vec::with_capacity(k + Self::selected_after(k)),
            bound: None,
        }
    }

    /// The scores that come in between two selections.
    fn selected_after(k: usize) -> usize {
        k / 8 + 1
    }

    /// Take a score, and say whether the bound may have changed for it.
    #[inline]
    pub(super) fn offer(&mut self, score: f32) -> bool {
        if self.k == 0 || self.bound.is_some_and(|bound| score <= bound) {
            return false;
        }
        self.best.push(score);
        let new = if self.bound.is_some() {
            Self::selected_after(self.k)
        } else {
            0
        };
        let due = self.best.len() >= self.k + new;
        if due {
            self.settle();
        }
        due
    }

    /// Leave only the best `k` scores, and bring the bound up to them.
    fn settle(&mut self) {
        if self.k == 0 || self.best.len() < self.k {
            return;
        }
        let (_, kth, _) = self
            .best
            .select_nth_unstable_by(self.k - 1, |a, b| b.total_cmp(a));
        self.bound = Some(*kth);
        self.best.truncate(self.k);
    }

    /// A score the `k`-th best is at or above, once `k` rows were offered.
    fn bound(&self) -> Option<f32> {
        self.bound
    }
}

/// Trial: how far the shared floor may prune a share-first walk once its
/// share beam has ended. The walk keeps its `r` best scores, where `r` is
/// the rows it has found at or above the shared floor plus the margin its
/// share beam had over its share (`lambda * sigma` and the spare), never
/// fewer than the share beam and never more than the full beam. A shard
/// that holds no more than its share stops where its share beam stopped;
/// one that keeps finding rows above the shared floor widens with them, and
/// keeps the margin for the graph to route through.
pub(super) struct LiveClamp {
    min_r: usize,
    max_r: usize,
    margin: usize,
    r: usize,
    /// Every score the walk has seen, to choose the best `r` again.
    scores: Vec<f32>,
    /// Scores at or above `at`, the shared floor they were counted under.
    above: usize,
    at: f32,
    top: LocalTop,
}

impl LiveClamp {
    pub(super) fn new(share_beam: usize, full_beam: usize, margin: usize) -> Self {
        let min_r = share_beam.max(1);
        Self {
            min_r,
            max_r: full_beam.max(min_r),
            margin,
            r: min_r,
            scores: Vec::with_capacity(min_r),
            above: 0,
            at: f32::INFINITY,
            top: LocalTop::new(min_r),
        }
    }

    pub(super) fn offer(&mut self, score: f32) {
        counters::count(counters::CLAMP_OFFERS, 1);
        self.scores.push(score);
        self.top.offer(score);
        // `r` follows only the rows above the floor, and the margin it
        // starts from.
        if score >= self.at {
            self.above += 1;
            self.grow();
        } else if self.scores.len() == 1 {
            self.grow();
        }
    }

    /// Count again under a new shared floor.
    pub(super) fn floor_is(&mut self, floor: f32) {
        if floor == self.at || !floor.is_finite() {
            return;
        }
        self.at = floor;
        counters::count(counters::CLAMP_RECOUNT, self.scores.len() as u64);
        self.above = self.scores.iter().filter(|&&s| s >= floor).count();
        self.grow();
    }

    /// Widen `r` to the rows found above the shared floor plus the margin,
    /// an eighth at a time so the best `r` are chosen again only rarely.
    fn grow(&mut self) {
        if self.widen() && self.r < self.max_r {
            self.choose_again();
        }
    }

    /// Take `r` up to the rows found above the shared floor plus the
    /// margin, an eighth past it; true when it grew.
    #[inline]
    fn widen(&mut self) -> bool {
        if self.r >= self.max_r {
            return false;
        }
        let room = self.margin.max((self.above as f64 * grow_ratio()) as usize);
        let want = (self.above + room).clamp(self.min_r, self.max_r);
        if want <= self.r {
            return false;
        }
        self.r = (want + want / 8).min(self.max_r);
        true
    }

    /// What [`Self::offer`] does for each of `scores`, `r` growing in the
    /// same steps, with the best `r` chosen at most once at the end.
    pub(super) fn offer_all(&mut self, scores: impl Iterator<Item = f32>) {
        let (from, before) = (self.scores.len(), self.r);
        self.scores.reserve(scores.size_hint().0);
        self.widen();
        for score in scores {
            counters::count(counters::CLAMP_OFFERS, 1);
            self.scores.push(score);
            if score >= self.at {
                self.above += 1;
                self.widen();
            }
        }
        if self.r >= self.max_r {
            return;
        }
        if self.r != before {
            self.choose_again();
        } else {
            for &score in &self.scores[from..] {
                self.top.offer(score);
            }
        }
    }

    /// Choose the best `r` of every score again.
    fn choose_again(&mut self) {
        let mut top = LocalTop::new(self.r);
        counters::count(counters::CLAMP_REBUILD, self.scores.len() as u64);
        for &score in &self.scores {
            top.offer(score);
        }
        top.settle();
        self.top = top;
    }

    /// A score the walk's `r`-th best is at or above; `None` once the walk
    /// may use its full beam, or before `r` rows were seen.
    fn bound(&self) -> Option<f32> {
        (self.r < self.max_r).then(|| self.top.bound()).flatten()
    }
}

/// The room a widening walk keeps past the rows it found above the shared
/// floor, as a multiple of them, when that is more than its margin: 1, so
/// a busy shard keeps a beam twice the rows it found.
/// `PROTOMOLT_TRIAL_SHARE_FIRST_GROW` overrides it for measurement, in a
/// build with the `trial-knobs` feature.
fn grow_ratio() -> f64 {
    static G: std::sync::OnceLock<f64> = std::sync::OnceLock::new();
    *G.get_or_init(|| {
        let set = std::env::var("PROTOMOLT_TRIAL_SHARE_FIRST_GROW").ok();
        set.filter(|_| cfg!(any(test, feature = "trial-knobs")))
            .and_then(|v| v.parse().ok())
            .unwrap_or(1.0)
    })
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
    /// The rows the next batch may carry.
    held: Vec<Key>,
    /// A row whose traversal score is under this is proven of no use, see
    /// [`Self::useful_floor`].
    useless_under: f64,
    /// A row needs at least this score to leave.
    leaves_from: f32,
    /// The batch being sent, reused from one to the next.
    scores: Vec<f32>,
    slots: Vec<i64>,
    pub(super) sink: &'a mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
    pub(super) control: &'a mut dyn FnMut() -> VectorStreamControl,
    pub(super) stopped: bool,
    pub(super) emitted: usize,
    /// The walk went past its deterministic end: every row from here on is
    /// opportunistic.
    pub(super) opportunistic: bool,
    /// Trial: the best scores this walk has seen, which bound how far the
    /// live floor may prune it: never past the walk's own share beam.
    /// `None` keeps the live floor out of the walk.
    pub(super) live_clamp: Option<LiveClamp>,
    /// The walk's own margin under a fixed prune floor: the floor prunes
    /// the walk only below the `r`-th best score it has seen, `r` being the
    /// rows it found at or above the prune floor plus room for the graph to
    /// route through.
    cap_clamp: Option<CapClamp>,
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
        let mut hook = Self {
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
            held: Vec::with_capacity(STREAM_BATCH_ROWS),
            useless_under: f64::NEG_INFINITY,
            leaves_from: f32::NEG_INFINITY,
            scores: Vec::new(),
            slots: Vec::new(),
            sink,
            control,
            stopped: false,
            emitted: 0,
            opportunistic: false,
            live_clamp: None,
            cap_clamp: None,
            share_first_ef: None,
        };
        hook.floors_changed();
        hook
    }

    /// Trial: let the live floor prune the walk, bounded by the `clamp`-th
    /// best score the walk has seen.
    pub(super) fn with_live_clamp(mut self, clamp: LiveClamp) -> Self {
        self.live_clamp = Some(clamp);
        self
    }

    /// Keep a routing margin under the prune floor. The clamp counts rows
    /// against the prune floor, which never moves, so the rows the walk
    /// reaches still never depend on when a live floor arrived.
    pub(super) fn with_cap_clamp(mut self, clamp: CapClamp) -> Self {
        self.cap_clamp = Some(clamp);
        self
    }

    /// The prune floor as the walk reads it: under a cap clamp, the lower
    /// of the prune floor and the clamp's bound, and no floor at all until
    /// the clamp has a bound.
    fn walk_prune(&self) -> f32 {
        match &self.cap_clamp {
            Some(clamp) => clamp
                .bound()
                .map_or(f32::NEG_INFINITY, |bound| self.prune.min(bound)),
            None => self.prune,
        }
    }

    /// Tell the clamp the shared floor now in force.
    pub(super) fn clamp_floor_changed(&mut self) {
        let floor = *self.floor;
        if let Some(clamp) = self.live_clamp.as_mut() {
            clamp.floor_is(floor);
        }
    }

    /// Bring the two scores every row is held to up to date with the floors
    /// and the local tops.
    fn floors_changed(&mut self) {
        let kth = self.reader_kth();
        self.leaves_from = kth.map_or(self.emit_floor(), |kth| kth.max(self.emit_floor()));
        self.useless_under = (f64::from(self.useful_floor()) - self.slack).next_down();
    }

    /// Bring the local tops up to the last row offered.
    fn settle_tops(&mut self) {
        if let Some(local) = &mut self.local {
            local.settle();
        }
        if let ReaderTop::Own(top) = &mut self.top {
            top.settle();
        }
        self.floors_changed();
    }

    /// The local `k`-th best score of the whole stream, once it has ended
    /// and `k` rows were offered.
    pub(super) fn local_kth(&mut self) -> Option<f32> {
        let local = self.local.as_mut()?;
        local.settle();
        local.bound()
    }

    /// The best `n` scores of the whole stream, best first, once it has
    /// ended, out of a local top of at least as many.
    pub(super) fn local_best(&mut self, n: usize) -> Vec<f32> {
        let Some(local) = self.local.as_mut() else {
            return Vec::new();
        };
        local.settle();
        let mut best = local.best.clone();
        best.sort_unstable_by(|a, b| b.total_cmp(a));
        best.truncate(n);
        best
    }

    /// The floor a row must meet to leave: the live floor or the prune
    /// floor, whichever is higher.
    pub(super) fn emit_floor(&self) -> f32 {
        self.floor.max(self.prune)
    }

    /// A score the last row the reader can keep so far is at or above, once
    /// there are that many. Opportunistic rows are not counted among them.
    fn reader_kth(&self) -> Option<f32> {
        match &self.top {
            _ if self.opportunistic => None,
            ReaderTop::Unsaid => None,
            ReaderTop::Local => self.local.as_ref().and_then(LocalTop::bound),
            ReaderTop::Own(top) => top.bound(),
        }
    }

    /// The lowest score that is still of use: a row under it neither leaves
    /// nor enters the local top, so it needs no scalar score.
    pub(super) fn useful_floor(&self) -> f32 {
        let leaves = self.leaves_from;
        match &self.local {
            Some(local) if !self.opportunistic => {
                let enters = local.bound().unwrap_or(f32::NEG_INFINITY);
                self.prune.max(enters.min(leaves))
            }
            _ => leaves,
        }
    }

    /// Whether the traversal score of a row proves its scalar score under
    /// [`Self::useful_floor`].
    #[inline]
    fn proven_useless(&self, traversal_score: f32) -> bool {
        f64::from(traversal_score) < self.useless_under && traversal_score.is_finite()
    }

    pub(super) fn apply(&mut self, decision: VectorStreamControl) {
        match decision {
            VectorStreamControl::Continue => {}
            VectorStreamControl::RaiseFloor(raised) => {
                if raised > *self.floor {
                    *self.floor = raised;
                    self.floors_changed();
                    self.clamp_floor_changed();
                }
            }
            VectorStreamControl::Stop => self.stopped = true,
        }
    }

    pub(super) fn flush(&mut self) {
        if self.held.is_empty() || self.stopped {
            self.held.clear();
            return;
        }
        self.settle_tops();
        let from = self.leaves_from;
        self.held.retain(|row| row.scored().score >= from);
        if self.held.is_empty() {
            return;
        }
        self.held.sort_unstable_by(|a, b| b.cmp(a));
        self.scores.clear();
        self.slots.clear();
        for row in self.held.drain(..).map(Key::scored) {
            self.scores.push(row.score);
            self.slots.push(i64::from(row.node));
        }
        self.flushed_once = true;
        counters::count(counters::FLUSHES, 1);
        self.batch_rows = (2 * self.batch_rows).min(STREAM_BATCH_MOST_ROWS);
        self.emitted += self.scores.len();
        let decision = (self.sink)(&VectorStreamBatch {
            query_index: self.query_index,
            block_base: 0,
            scores: &self.scores,
            slots: &self.slots,
            opportunistic: self.opportunistic,
        });
        self.apply(decision);
    }
}

impl Hook for StreamHook<'_> {
    #[inline]
    fn scored(&mut self, node: u32, traversal_score: f32, row: &[f32]) {
        counters::count(counters::HOOK_ROWS, 1);
        if let Some(clamp) = self.live_clamp.as_mut() {
            clamp.offer(traversal_score);
        }
        if let Some(clamp) = self.cap_clamp.as_mut() {
            clamp.offer(traversal_score);
        }
        if self.stopped || self.proven_useless(traversal_score) {
            return;
        }
        counters::count(counters::RESCORES, 1);
        let score = crate::exact_vectors::dot(row, self.query);
        if score < self.prune {
            return;
        }
        if !self.opportunistic {
            let mut changed = false;
            if let Some(local) = &mut self.local {
                changed |= local.offer(score);
            }
            if let ReaderTop::Own(top) = &mut self.top {
                changed |= top.offer(score);
            }
            if changed {
                self.floors_changed();
            }
        }
        if score >= self.leaves_from {
            let node = self.node_to_row.map_or(node, |m| m[node as usize]);
            counters::count(counters::HELD, 1);
            self.held.push(Key::of(Scored { score, node }));
            if self.held.len() >= self.batch_rows {
                self.flush();
            }
        }
    }

    fn hop(&mut self) -> bool {
        self.hops += 1;
        if !self.stopped {
            counters::count(counters::POLLS, 1);
            let decision = (self.control)();
            self.apply(decision);
        }
        if !self.stopped
            && !self.flushed_once
            && self.hops >= STREAM_FIRST_FLUSH_HOPS
            && self.held.len() >= STREAM_FIRST_FLUSH_ROWS
        {
            self.flush();
        }
        !self.stopped
    }

    #[inline]
    fn current_floor(&self) -> f32 {
        // The clamp's bound lags its true k-th from below, so the floor
        // only ever errs toward keeping more of the walk.
        let prune = self.walk_prune();
        match self.live_clamp.as_ref().and_then(LiveClamp::bound) {
            Some(clamp) => prune.max(self.floor.min(clamp)),
            None => prune,
        }
    }

    /// An opportunistic walk keeps candidates down to the lower of the
    /// prune floor and the live floor, so a later live floor narrows only
    /// the rows past the deterministic end.
    #[inline]
    fn candidate_floor(&self) -> f32 {
        self.walk_prune().min(*self.floor)
    }

    /// Send the deterministic rows held so far, then tag every later batch.
    fn opportunistic(&mut self) {
        self.flush();
        self.opportunistic = true;
        self.floors_changed();
    }
}
