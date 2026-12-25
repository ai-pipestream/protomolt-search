//! The best rows a streaming scan has found on its own shard. With
//! `StartStreamSearch.keep_rows` the caller keeps only that many rows, so a
//! row under as many better ones of the same shard is in no answer. The scan
//! needs no word from the coordinator to leave it out.

use crate::best_rows::{BestRows, Ranked};
use crate::node::*;
use crate::pb::StartStreamSearch;
use crate::vector::VectorStreamBatch;

/// Refuse a number of rows that a scan cannot cut by.
pub(crate) fn check_keep_rows(start: &StartStreamSearch) -> Result<(), Status> {
    match start.keep_rows {
        Some(0) => Err(Status::invalid_argument("keep_rows must be at least 1")),
        Some(_) if start.collapse_parents => Err(Status::invalid_argument(
            "keep_rows counts rows; a collapse stream keeps parents",
        )),
        _ => Ok(()),
    }
}

/// A score alone. No scan emits a NaN score.
struct Score(f32);

impl Ranked for Score {
    fn rank(&self, other: &Self) -> std::cmp::Ordering {
        other.0.total_cmp(&self.0)
    }
}

/// The best scores of one scan, and what is left of the batch at hand.
pub(super) struct OwnTop {
    /// The rows given back by every cut.
    kept: u64,
    best: BestRows<Score>,
    slots: Vec<i64>,
    scores: Vec<f32>,
}

impl OwnTop {
    /// `None` where the caller names no number of rows.
    pub(super) fn of(start: &StartStreamSearch) -> Option<Self> {
        start.keep_rows.map(|keep| Self {
            kept: 0,
            best: BestRows::new(keep as usize),
            slots: Vec::new(),
            scores: Vec::new(),
        })
    }

    /// The score a row needs to be among the best: that of the last of them
    /// when they were last selected. Rows equal to it still count, as the caller orders ties.
    pub(super) fn floor(&self) -> Option<f32> {
        self.best.last().map(|last| last.0)
    }

    /// How many rows the cuts have given back.
    pub(super) fn kept(&self) -> u64 {
        self.kept
    }

    /// Count the rows of `batch` in, and give back those that may still be
    /// in an answer, in the order they came.
    pub(super) fn cut<'a>(&'a mut self, batch: &VectorStreamBatch<'_>) -> VectorStreamBatch<'a> {
        // A negative slot is padding, not a row.
        let rows = || {
            let all = batch.slots.iter().zip(batch.scores);
            all.filter(|(slot, _)| **slot >= 0)
        };
        for (_, &score) in rows() {
            let score = Score(score);
            if self.best.admits(&score) {
                self.best.push(score);
            }
        }
        drop(self.best.select());
        let floor = self.floor().unwrap_or(f32::NEG_INFINITY);
        self.slots.clear();
        self.scores.clear();
        for (&slot, &score) in rows() {
            if score >= floor {
                self.slots.push(slot);
                self.scores.push(score);
            }
        }
        self.kept += self.slots.len() as u64;
        VectorStreamBatch {
            query_index: batch.query_index,
            block_base: batch.block_base,
            scores: &self.scores,
            slots: &self.slots,
            opportunistic: batch.opportunistic,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn top(keep: Option<u32>) -> Option<OwnTop> {
        OwnTop::of(&StartStreamSearch {
            keep_rows: keep,
            ..Default::default()
        })
    }

    fn cut(top: &mut OwnTop, rows: &[(i64, f32)]) -> Vec<i64> {
        let (slots, scores): (Vec<i64>, Vec<f32>) = rows.iter().copied().unzip();
        let batch = VectorStreamBatch {
            query_index: 0,
            block_base: 0,
            scores: &scores,
            slots: &slots,
            opportunistic: false,
        };
        let kept = top.cut(&batch);
        assert_eq!(kept.slots.len(), kept.scores.len());
        kept.slots.to_vec()
    }

    #[test]
    fn a_scan_whose_caller_names_no_number_of_rows_is_not_cut() {
        assert!(top(None).is_none());
    }

    #[test]
    fn no_rows_and_a_collapse_are_refused() {
        for (keep_rows, collapse_parents, said) in [
            (Some(0), false, "at least 1"),
            (Some(3), true, "keeps parents"),
        ] {
            let refused = check_keep_rows(&StartStreamSearch {
                keep_rows,
                collapse_parents,
                ..Default::default()
            });
            let refused = refused.unwrap_err();
            assert_eq!(refused.code(), tonic::Code::InvalidArgument);
            assert!(refused.message().contains(said), "{refused}");
        }
    }

    #[test]
    fn a_batch_keeps_the_best_rows_so_far_with_every_tie_of_the_last_one() {
        let mut top = top(Some(2)).unwrap();
        assert_eq!(cut(&mut top, &[(0, -1.0)]), [0]);
        assert_eq!(top.floor(), None, "one row of two is no floor yet");
        let batch = [(1, -2.0), (2, 0.5), (3, -1.0), (4, -1.0)];
        assert_eq!(cut(&mut top, &batch), [2, 3, 4]);
        assert_eq!(top.floor(), Some(-1.0));
        assert_eq!(cut(&mut top, &[(5, -1.5)]), [0_i64; 0]);
        assert_eq!(cut(&mut top, &[(6, 0.5), (7, 0.25), (8, 0.5)]), [6, 8]);
        assert_eq!(top.floor(), Some(0.5));
        assert_eq!(top.kept(), 6);
        assert_eq!(
            cut(&mut top, &[(-1, 9.0), (9, 0.5)]),
            [9],
            "padding is no row"
        );
    }
}
