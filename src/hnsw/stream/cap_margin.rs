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
//! them. A request's floor greediness `g` (`floor_greediness_ppm`) keeps
//! `1 - g` of that room: a greedy walk trades rows for speed, and one with
//! `g = 1` prunes at the floor itself.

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
        } else if self
            .best
            .peek()
            .is_some_and(|Reverse(worst)| score > *worst)
        {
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

    /// What [`Self::offer`] does for each of `scores`.
    pub(in crate::hnsw) fn offer_all(&mut self, scores: impl Iterator<Item = f32>) {
        for score in scores {
            self.offer(score);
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

    /// How many scores it has taken.
    #[cfg(test)]
    pub(in crate::hnsw) fn seen(&self) -> usize {
        self.best.len() + self.rest.len()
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
    Some(clamp_under(floor, ef, options))
}

/// The margin of a walk with beam `ef` under `floor`, for the floor
/// greediness of `options`.
pub(super) fn clamp_under(floor: f32, ef: usize, options: &VectorSearchOptions<'_>) -> CapClamp {
    let greediness = options.floor_prune.map_or(0, |spec| spec.greediness_ppm);
    let keep = 1.0 - (f64::from(greediness) / 1_000_000.0).clamp(0.0, 1.0);
    let (rows, grow) = shape();
    let rows = (rows as f64 * keep) as usize;
    CapClamp::new(floor, (rows, grow * keep), ef)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vector::FloorPruneSpec;

    fn greedy(greediness_ppm: u32) -> VectorSearchOptions<'static> {
        VectorSearchOptions::new().with_floor_prune(FloorPruneSpec {
            enabled: true,
            floor_k: 10,
            share_ppm: 1_000_000,
            greediness_ppm,
            clamp_min: 1,
        })
    }

    /// Three rows over the floor and ten under it: the margin keeps the walk
    /// whole, a greedy walk prunes at its third best row, and a half greedy
    /// one keeps half the room.
    #[test]
    fn greediness_trades_the_margin_away() {
        let scores = [0.9, 0.8, 0.7]
            .into_iter()
            .chain((0..10).map(|i| 0.4 - i as f32 / 100.0));
        let bound = |options: &VectorSearchOptions<'_>| {
            let mut clamp = clamp_under(0.5, 1_000, options);
            clamp.offer_all(scores.clone());
            (clamp.bound(), clamp.r)
        };
        assert_eq!(bound(&VectorSearchOptions::new()), (None, 73));
        assert_eq!(bound(&greedy(0)), (None, 73));
        assert_eq!(bound(&greedy(1_000_000)), (Some(0.7), 3));
        let (half, r) = bound(&greedy(500_000));
        assert_eq!((half, r), (None, 37));
    }
}
