//! The routing margin a walk keeps under a fixed prune floor.
//!
//! A prune floor such as a seeded cap sits just under the `k`-th best score
//! of the whole search. On a shard that holds its share of the answer that
//! is about its own `k * share`-th best row, so a walk cut at the floor is a
//! walk whose beam ends exactly at the rows it must return, and the last of
//! those are the rows a graph walk misses. The walk therefore keeps the
//! best `found + room` rows it has scored, where `found` counts the rows at
//! or above the floor and `room` is the larger of [`MARGIN_ROWS`] and
//! [`MARGIN_GROW`] times `found`; the floor prunes only below the last of
//! them.

use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;

use crate::vector::VectorSearchOptions;

/// The fewest rows the walk keeps past those it found above the floor.
pub(super) const MARGIN_ROWS: usize = 64;

/// The room past the rows found above the floor, as a multiple of them.
pub(super) const MARGIN_GROW: f64 = 6.0;

/// The best `r` scores a walk has seen, `r` growing with the rows it found
/// at or above a fixed floor. Each score enters a heap at most twice: once
/// when it is seen, once more when `r` grows past it.
pub(in crate::hnsw) struct CapClamp {
    floor: f32,
    margin: usize,
    grow: f64,
    r: usize,
    most: usize,
    found: usize,
    /// The best `r`, worst on top.
    best: BinaryHeap<Reverse<Score>>,
    /// Every other score, best on top.
    rest: BinaryHeap<Score>,
}

impl CapClamp {
    fn new(floor: f32, (margin, grow): (usize, f64), most: usize) -> Self {
        let r = margin.clamp(1, most.max(1));
        Self {
            floor,
            margin,
            grow,
            r,
            most,
            found: 0,
            best: BinaryHeap::with_capacity(r + 1),
            rest: BinaryHeap::new(),
        }
    }

    /// Take the traversal score of a row the walk scored.
    #[inline]
    pub(in crate::hnsw) fn offer(&mut self, score: f32) {
        if self.r >= self.most {
            return;
        }
        let score = Score(score);
        if self.best.len() < self.r {
            self.best.push(Reverse(score));
        } else if self.best.peek().is_some_and(|Reverse(worst)| score > *worst) {
            if let Some(Reverse(out)) = self.best.pop() {
                self.rest.push(out);
            }
            self.best.push(Reverse(score));
        } else {
            self.rest.push(score);
        }
        if score.0 >= self.floor {
            self.found += 1;
            self.widen();
        }
    }

    /// Take `r` up to the rows found plus their room, an eighth past it.
    fn widen(&mut self) {
        let room = self.margin.max((self.found as f64 * self.grow) as usize);
        let want = (self.found + room).min(self.most);
        if want <= self.r {
            return;
        }
        self.r = (want + want / 8).min(self.most);
        if self.r >= self.most {
            self.best = BinaryHeap::new();
            self.rest = BinaryHeap::new();
            return;
        }
        while self.best.len() < self.r {
            let Some(next) = self.rest.pop() else { break };
            self.best.push(Reverse(next));
        }
    }

    /// A score the walk's `r`-th best is at or above; `None` before `r`
    /// rows were seen, and once the walk may use its whole beam.
    #[inline]
    pub(in crate::hnsw) fn bound(&self) -> Option<f32> {
        if self.r >= self.most || self.best.len() < self.r {
            return None;
        }
        self.best.peek().map(|Reverse(worst)| worst.0)
    }
}

/// A score ordered by `total_cmp`.
#[derive(Clone, Copy, PartialEq)]
struct Score(f32);

impl Eq for Score {}

impl PartialOrd for Score {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Score {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

/// The margin of a walk with beam `ef` under `options`, or `None` when no
/// fixed prune floor cuts it.
pub(super) fn cap_clamp(options: &VectorSearchOptions<'_>, ef: usize) -> Option<CapClamp> {
    let floor = options.prune_floor.filter(|floor| floor.is_finite())?;
    Some(CapClamp::new(floor, shape(), ef))
}

/// [`MARGIN_ROWS`] and [`MARGIN_GROW`], or for measurement
/// `PROTOMOLT_TRIAL_CAP_MARGIN_ROWS` and `..._GROW` in a build with the
/// `trial-knobs` feature.
fn shape() -> (usize, f64) {
    static S: std::sync::OnceLock<(usize, f64)> = std::sync::OnceLock::new();
    *S.get_or_init(|| {
        let var = |name: &str| {
            std::env::var(name)
                .ok()
                .filter(|_| cfg!(any(test, feature = "trial-knobs")))
        };
        let rows = var("PROTOMOLT_TRIAL_CAP_MARGIN_ROWS").and_then(|v| v.parse().ok());
        let grow = var("PROTOMOLT_TRIAL_CAP_MARGIN_GROW").and_then(|v| v.parse().ok());
        (rows.unwrap_or(MARGIN_ROWS), grow.unwrap_or(MARGIN_GROW))
    })
}
