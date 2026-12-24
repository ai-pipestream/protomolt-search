//! The best rows of a stream of rows, kept by selection.
//!
//! A deep search passes tens of thousands of rows through its collectors
//! while the scans wait for the next floor. A heap reorders itself for every
//! row it takes, about the logarithm of its size in steps that each miss the
//! cache. Here a row is only appended, and once enough have come in, one
//! selection parts the best from the rest, a few steps for each row.

use std::cmp::Ordering;

/// A row with a total order: `Less` is the better one, as a sort puts the
/// best first.
pub(crate) trait Ranked {
    fn rank(&self, other: &Self) -> Ordering;
}

/// The best `keep` rows offered, and those that came in since the last
/// selection.
pub(crate) struct BestRows<T> {
    keep: usize,
    /// Once `full`, the best `keep` of the last selection, the worst of them
    /// at `keep - 1`, and then the rows that came in since.
    rows: Vec<T>,
    full: bool,
}

/// A selection runs for one new row in this many kept, so that single rows
/// that trickle in do not each cost one.
const KEPT_PER_NEW: usize = 64;

impl<T: Ranked> BestRows<T> {
    /// `keep` is at least 1.
    pub(crate) fn new(keep: usize) -> Self {
        assert!(keep > 0, "the best of no rows");
        Self {
            keep,
            rows: Vec::new(),
            full: false,
        }
    }

    /// The worst of the best `keep` rows at the last selection, once there
    /// were that many. A row that ranks no better is not among the best.
    pub(crate) fn last(&self) -> Option<&T> {
        self.full.then(|| &self.rows[self.keep - 1])
    }

    /// Whether `row` may be among the best.
    pub(crate) fn admits(&self, row: &T) -> bool {
        let last = self.last();
        last.is_none_or(|last| row.rank(last) == Ordering::Less)
    }

    /// Take a row that [`Self::admits`] let in.
    pub(crate) fn push(&mut self, row: T) {
        self.rows.push(row);
    }

    /// Part the best from the rest when enough rows came in, and give back
    /// the rest.
    pub(crate) fn select(&mut self) -> impl Iterator<Item = T> + '_ {
        let new = self.rows.len() - if self.full { self.keep } else { 0 };
        let due = if self.full {
            new.saturating_mul(KEPT_PER_NEW) >= self.keep
        } else {
            new >= self.keep
        };
        self.part(due)
    }

    /// Part the best from the rest however few rows came in, and give back
    /// the rest.
    pub(crate) fn settle(&mut self) -> impl Iterator<Item = T> + '_ {
        self.part(self.rows.len() >= self.keep)
    }

    fn part(&mut self, now: bool) -> std::vec::Drain<'_, T> {
        let from = if now {
            let last = self.keep - 1;
            self.rows.select_nth_unstable_by(last, T::rank);
            self.full = true;
            self.keep
        } else {
            self.rows.len()
        };
        self.rows.drain(from..)
    }

    /// The rows held, in no order. After [`Self::settle`] they are the best.
    pub(crate) fn rows(&self) -> &[T] {
        &self.rows
    }

    /// Take every row out, in no order.
    pub(crate) fn take(&mut self) -> Vec<T> {
        self.full = false;
        std::mem::take(&mut self.rows)
    }

    /// Take the best rows out, the best one first.
    pub(crate) fn into_sorted(mut self) -> Vec<T> {
        drop(self.settle());
        self.rows.sort_unstable_by(T::rank);
        self.rows
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    impl Ranked for (i32, u32) {
        fn rank(&self, other: &Self) -> Ordering {
            other.0.cmp(&self.0).then(self.1.cmp(&other.1))
        }
    }

    fn offer(best: &mut BestRows<(i32, u32)>, row: (i32, u32)) -> bool {
        let admitted = best.admits(&row);
        if admitted {
            best.push(row);
        }
        admitted
    }

    #[test]
    fn the_best_rows_are_those_a_sort_puts_first() {
        for (keep, every) in [(1, 1), (7, 3), (100, 40), (100, 1), (700, 90), (5_000, 1)] {
            let mut best = BestRows::new(keep);
            let mut state = 7_u32;
            let mut all = Vec::new();
            let mut gone = Vec::new();
            for number in 0..2_000 {
                state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                // Few scores, so that many rows tie.
                let row = ((state >> 16) as i32 % 50, number);
                all.push(row);
                if !offer(&mut best, row) {
                    gone.push(row);
                }
                if number % every == 0 {
                    gone.extend(best.select());
                }
                if let Some(last) = best.last() {
                    let better = all.iter().filter(|row| row.rank(last).is_lt());
                    assert!(better.count() >= keep - 1, "the last row is no bound");
                }
            }
            gone.extend(best.settle());
            all.sort_by(Ranked::rank);
            let rest = all.split_off(keep.min(all.len()));
            assert_eq!(best.into_sorted(), all, "keep {keep}, batches of {every}");
            gone.sort_by(Ranked::rank);
            assert_eq!(gone, rest, "every other row is given back or refused");
        }
    }

    #[test]
    fn few_rows_have_no_last_one() {
        let mut best = BestRows::new(3);
        for row in [(1, 0), (2, 1)] {
            assert!(offer(&mut best, row));
        }
        assert_eq!(best.settle().count(), 0);
        assert_eq!(best.last(), None);
        assert!(offer(&mut best, (0, 2)));
        assert_eq!(best.select().count(), 0);
        assert_eq!(best.last(), Some(&(0, 2)));
        assert!(!offer(&mut best, (0, 3)));
        assert_eq!(best.take().len(), 3);
        assert_eq!(best.last(), None, "an emptied collection starts again");
    }
}
