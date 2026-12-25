//! Ruling a row out by the first part of it.
//!
//! What a query's product with the rest of a row can add is at most the
//! product of the two rests' norms (Cauchy-Schwarz), and the rest of a row
//! has what its first part leaves of its norm. When that cannot lift the row
//! to the score it needs, the rest is never read. Models that order their
//! dimensions by variance put most of a row's norm up front, and there it
//! rules most rows out; where it does not, the pass notices and stops trying.

use super::super::distance::{dot_underflow_slack, kernel_row_slack};
use super::{LinkCells, View, SCORE_CHUNK_NODES};

/// Rows shorter than this are read whole.
const LEAST_DIM: usize = 64;
/// Rows tried before the share of them left is weighed.
const TRIED_ROWS: u32 = 1024;
/// Rows read whole after a trial that left most of its rows, before the
/// next: the score a row needs has risen by then.
const RESTED_ROWS: u32 = 8 * TRIED_ROWS;

/// The first-part test of one query's pass over rows.
pub(in crate::hnsw) struct FirstPart<'a> {
    q: &'a [f32],
    /// Values in the first part; none when the rows are too short for it.
    width: usize,
    /// The norm of the query past them.
    rest: f64,
    slack_per_norm: f64,
    tried: u32,
    left: u32,
    resting: u32,
}

impl<'a> FirstPart<'a> {
    pub(in crate::hnsw) fn new(q: &'a [f32], slack_per_norm: f64) -> Self {
        let width = if q.len() < LEAST_DIM {
            0
        } else {
            // Half of the values, in whole cache lines.
            q.len() / 2 / 16 * 16
        };
        let squares = q[width..].iter().map(|&x| f64::from(x).powi(2));
        Self {
            q,
            width,
            rest: squares.sum::<f64>().sqrt(),
            slack_per_norm,
            tried: 0,
            left: 0,
            resting: 0,
        }
    }

    /// Cache lines of a row worth loading ahead of [`Self::keep_possible`].
    pub(in crate::hnsw) fn prefetch_lines<L: LinkCells + ?Sized>(
        &self,
        view: &View<'_, L>,
    ) -> usize {
        let whole = self.width == 0 || self.resting > 0;
        (view.kernel).prefetch_lines(if whole { view.dim } else { self.width })
    }

    /// Leave in `chunk`, in order, only the rows whose scalar score may be
    /// `bar` or more, and return how many. All of them, unread, while there
    /// is no bar or the test is not worth its cost.
    pub(in crate::hnsw) fn keep_possible<L: LinkCells + ?Sized>(
        &mut self,
        view: &View<'_, L>,
        chunk: &mut [u32],
        bar: Option<f64>,
    ) -> usize {
        let rows = chunk.len();
        let Some(bar) = bar.filter(|bar| self.width > 0 && bar.is_finite()) else {
            return rows;
        };
        if self.resting > 0 {
            self.resting = self.resting.saturating_sub(rows as u32);
            return rows;
        }
        let mut scores = [0.0f32; SCORE_CHUNK_NODES];
        let lines = view.kernel.prefetch_lines(self.width);
        let first = &self.q[..self.width];
        view.kernel.score_nodes(
            first,
            view.rows,
            view.dim,
            chunk,
            lines,
            &mut scores[..rows],
        );
        let mut left = 0;
        for at in 0..rows {
            let node = chunk[at];
            if self.may_reach(view, node, scores[at], bar) {
                chunk[left] = node;
                left += 1;
            }
        }
        self.weigh(rows as u32, left as u32);
        left
    }

    fn may_reach<L: LinkCells + ?Sized>(
        &self,
        view: &View<'_, L>,
        node: u32,
        score: f32,
        bar: f64,
    ) -> bool {
        let inv = view.inv_norm[node as usize];
        if !(inv > 0.0 && inv.is_finite()) {
            return true;
        }
        let first = &view.row(node)[..self.width];
        let first_squares = f64::from(view.kernel.dot(first, first));
        let squares = f64::from(inv).powi(2).recip();
        // Both are sums of `dim` rounded products or fewer, and the products
        // of a very short row may have underflowed too.
        let rounding =
            squares * NORM_ROUNDING * view.dim as f64 + 2.0 * dot_underflow_slack(view.dim);
        let rest = (squares - first_squares + rounding).max(0.0).sqrt();
        let slack = 2.0 * kernel_row_slack(view.dim, self.slack_per_norm, inv);
        let most = f64::from(score) + self.rest * rest + slack;
        most >= bar || most.is_nan()
    }

    /// Rest when a trial left more than half of its rows: reading those
    /// twice costs more than the others save.
    fn weigh(&mut self, tried: u32, left: u32) {
        self.tried += tried;
        self.left += left;
        if self.tried >= TRIED_ROWS {
            if self.left > self.tried / 2 {
                self.resting = RESTED_ROWS;
            }
            (self.tried, self.left) = (0, 0);
        }
    }
}

/// The relative error of a squared norm for each value it sums, well above
/// what single-precision rounding leaves in it and in its reciprocal root.
const NORM_ROUNDING: f64 = 1e-6;
