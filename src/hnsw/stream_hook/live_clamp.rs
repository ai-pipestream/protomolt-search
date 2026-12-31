//! The trial clamp on how far a shared floor may prune a share-first walk.

use super::{counters, LocalTop};

/// Trial: how far the shared floor may prune a share-first walk once its
/// share beam has ended. The walk keeps its `r` best scores, where `r` is
/// the rows it has found at or above the shared floor plus the margin its
/// share beam had over its share (`lambda * sigma` and the spare), never
/// fewer than the share beam and never more than the full beam. A shard
/// that holds no more than its share stops where its share beam stopped;
/// one that keeps finding rows above the shared floor widens with them, and
/// keeps the margin for the graph to route through.
pub(in crate::hnsw) struct LiveClamp {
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
    pub(in crate::hnsw) fn new(share_beam: usize, full_beam: usize, margin: usize) -> Self {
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

    pub(in crate::hnsw) fn offer(&mut self, score: f32) {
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
    pub(in crate::hnsw) fn floor_is(&mut self, floor: f32) {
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
    pub(in crate::hnsw) fn offer_all(&mut self, scores: impl Iterator<Item = f32>) {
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
    pub(super) fn bound(&self) -> Option<f32> {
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
