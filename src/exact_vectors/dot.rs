//! The inner product of an FP32 row and a query, one row or eight at a time.
//!
//! A score is the sum of the products in row order, to the last bit, on every
//! machine and however the rows were shared out. That order makes a single row
//! slow, because each addition waits for the one before it. Rows side by side
//! do not wait for each other, so [`RowBatches`] takes eight at once and keeps
//! the order within each.

use crate::hnsw::distance::prefetch;

/// Rows scored side by side.
const ROWS: usize = 8;
/// Values taken from each row at a time.
const STEP: usize = 4;
/// Steps in a cache line of 64 bytes.
const LINE: usize = 4;
/// Whether to ask for the next rows while these are scored. The walks measured
/// that it costs more than it gives on the shared memory of small ARM boards
/// ([`crate::hnsw::distance::Kernel::prefetch_lines`]).
const READ_AHEAD: bool = cfg!(target_arch = "x86_64");

type Rows<'a> = [&'a [f32]; ROWS];

/// The rerank's dot product: scalar accumulation in row order, so every
/// consumer that needs the same bits (the quality profile's brute ground
/// truth) reuses it rather than restating it.
pub fn dot(row: &[f32], query: &[f32]) -> f32 {
    row.iter().zip(query).map(|(a, b)| a * b).sum()
}

/// [`dot`] over little-endian bytes of unknown alignment: the same
/// scalar accumulation in row order, so the bits match the heap path.
pub(super) fn dot_bytes(row: &[u8], query: &[f32]) -> f32 {
    row.as_chunks::<4>()
        .0
        .iter()
        .zip(query)
        .map(|(bytes, q)| f32::from_le_bytes(*bytes) * q)
        .sum()
}

/// Four rows' sums after the next [`STEP`] values of each.
#[inline(always)]
fn add_step(sums: &mut [f32; 4], rows: [&[f32; STEP]; 4], query: &[f32; STEP]) {
    let [a, b, c, d] = rows;
    for at in 0..STEP {
        let values = [a[at], b[at], c[at], d[at]];
        for (sum, value) in sums.iter_mut().zip(values) {
            *sum += value * query[at];
        }
    }
}

/// The [`dot`] of `query` and each of `rows`, which are as long as it is.
/// `next` are the rows to score after these.
fn dot_rows(rows: &Rows, query: &[f32], next: Option<&Rows>) -> [f32; ROWS] {
    let (query_steps, query_rest) = query.as_chunks::<STEP>();
    let [a, b, c, d, e, f, g, h] =
        rows.map(|row| &row[..query.len()].as_chunks::<STEP>().0[..query_steps.len()]);
    // The sum of no products is minus zero, as `Iterator::sum` has it.
    let (mut low, mut high) = ([-0.0; 4], [-0.0; 4]);
    for (at, query) in query_steps.iter().enumerate() {
        if let Some(next) = next.filter(|_| at % LINE == 0) {
            for row in next {
                prefetch(&row[at * STEP..], 1);
            }
        }
        add_step(&mut low, [&a[at], &b[at], &c[at], &d[at]], query);
        add_step(&mut high, [&e[at], &f[at], &g[at], &h[at]], query);
    }
    let [a, b, c, d] = low;
    let [e, f, g, h] = high;
    let mut sums = [a, b, c, d, e, f, g, h];
    for (sum, row) in sums.iter_mut().zip(rows) {
        for (value, query) in row[query.len() - query_rest.len()..].iter().zip(query_rest) {
            *sum += value * query;
        }
    }
    sums
}

#[derive(Clone, Copy)]
struct Batch<'a> {
    keys: [usize; ROWS],
    rows: Rows<'a>,
}

/// Scores rows as [`dot`] does, eight at a time. Every row comes with a key,
/// under which its score comes back in this call or a later one, in the order
/// of the rows. [`Self::finish`] gives those still missing.
///
/// A full batch waits for the next one, to have its rows fetched meanwhile.
pub(crate) struct RowBatches<'a> {
    query: &'a [f32],
    batches: [Batch<'a>; 2],
    /// The batch that rows are added to, and how many it has. It is never
    /// full between calls.
    filling: usize,
    filled: usize,
    /// Whether the other batch is full and not scored yet.
    waiting: bool,
}

impl<'a> RowBatches<'a> {
    pub(crate) fn new(query: &'a [f32]) -> Self {
        let empty = Batch {
            keys: [0; ROWS],
            rows: [&[]; ROWS],
        };
        Self {
            query,
            batches: [empty; 2],
            filling: 0,
            filled: 0,
            waiting: false,
        }
    }

    /// Take `row`, which is as long as the query.
    #[inline]
    pub(crate) fn push(&mut self, key: usize, row: &'a [f32], scored: impl FnMut(usize, f32)) {
        let batch = &mut self.batches[self.filling];
        batch.keys[self.filled] = key;
        batch.rows[self.filled] = row;
        self.filled += 1;
        if self.filled == ROWS {
            self.score_waiting(READ_AHEAD, scored);
            self.waiting = true;
            self.filling = 1 - self.filling;
            self.filled = 0;
        }
    }

    /// Score the rows that still wait.
    pub(crate) fn finish(self, mut scored: impl FnMut(usize, f32)) {
        self.score_waiting(false, &mut scored);
        let last = &self.batches[self.filling];
        for (&key, row) in last.keys.iter().zip(last.rows).take(self.filled) {
            scored(key, dot(row, self.query));
        }
    }

    fn score_waiting(&self, read_ahead: bool, mut scored: impl FnMut(usize, f32)) {
        if !self.waiting {
            return;
        }
        let batch = &self.batches[1 - self.filling];
        let next = read_ahead.then_some(&self.batches[self.filling].rows);
        let scores = dot_rows(&batch.rows, self.query, next);
        for (&key, score) in batch.keys.iter().zip(scores) {
            scored(key, score);
        }
    }
}

#[cfg(test)]
#[path = "dot_tests.rs"]
mod tests;
