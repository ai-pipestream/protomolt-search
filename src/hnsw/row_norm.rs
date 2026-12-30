//! The largest norm among an index's rows, which bounds how far the
//! traversal kernel's score of any of them can be from the scalar score.
//!
//! A row's own norm gives a tighter bound, but reading it costs a cache miss
//! for nearly every row a walk scores. One bound for all rows costs nothing
//! and leaves a few more rows to the scalar scorer.

use std::sync::Mutex;

use super::{graph, HnswIndex};

/// The largest norm among the first so many rows. Rows are only added, and
/// putting them in another order changes no norm, so it holds for as long as
/// the index has that many.
#[derive(Default)]
pub(super) struct LargestNorm(Mutex<Option<(usize, f64)>>);

impl HnswIndex {
    /// The most the kernel's score of any row can fall short of the scalar
    /// score for `query`.
    pub(super) fn kernel_slack(&self, query: &[f32]) -> f64 {
        let norm = with_view!(self, |view| self.largest_norm.of(&view));
        self.slack_per_norm(query) * norm + super::distance::dot_underflow_slack(self.dim)
    }
}

impl LargestNorm {
    /// Goes on from the rows it already knows: only the rows added since
    /// the last call are read.
    fn of<L: graph::LinkCells + ?Sized>(&self, view: &graph::View<'_, L>) -> f64 {
        let mut known = self.0.lock().expect("no holder of this lock panics");
        let rows = view.inv_norm.len();
        let (from, largest) = match *known {
            Some((of, norm)) if of == rows => return norm,
            Some((of, norm)) if of < rows => (of, norm),
            _ => (0, 0.0),
        };
        let added = view.inv_norm[from..].iter().zip(from as u32..);
        let norms = added.map(|(&inv, node)| {
            if inv > 0.0 && inv.is_finite() {
                f64::from(inv).recip()
            } else {
                // Its squares are too small for an f32: take the norm in f64.
                let squares = view.row(node).iter().map(|&x| f64::from(x).powi(2));
                squares.sum::<f64>().sqrt()
            }
        });
        let norm = norms.fold(largest, f64::max);
        *known = Some((rows, norm));
        norm
    }

    /// How many rows the bound was last read over, if any.
    #[cfg(test)]
    pub(super) fn rows_known(&self) -> Option<usize> {
        let known = self.0.lock().expect("no holder of this lock panics");
        known.map(|(rows, _)| rows)
    }
}
