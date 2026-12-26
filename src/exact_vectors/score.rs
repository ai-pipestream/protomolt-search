//! FP32 scoring and row reads.

use std::sync::atomic::{AtomicU32, Ordering};

use super::cursor::{PageCounter, RowSource, StoreCursor, StoreView};
use super::*;

/// Row bytes that give a thread enough to do: starting one takes as long as
/// scoring 0.4 to 1 MiB of rows that are in memory.
const TASK_BYTES: usize = 1 << 20;
/// Reads from disk that give a thread enough to do. Each takes far longer
/// than scoring what it brings.
const TASK_READS: usize = 256;
/// What the system reads at once around a row that is not in memory yet.
const READ_BYTES: usize = 128 << 10;

/// How many of `parallelism` threads score `rows` rows that lie among `span`
/// rows of the store: as many as have enough to do, be it to score rows in
/// memory or to wait for rows on disk. Which it is cannot be told cheaply.
pub(super) fn useful_tasks(
    rows: usize,
    span: usize,
    row_bytes: usize,
    parallelism: usize,
) -> usize {
    let reads = rows.min((span * row_bytes).div_ceil(READ_BYTES));
    let to_read = reads.div_ceil(TASK_READS);
    let to_score = rows * row_bytes / TASK_BYTES;
    parallelism.min(to_read.max(to_score)).max(1)
}

/// The threads a request may score on: at most `most`. `take` is told how many
/// have enough to do, once that is known, and returns how many of them there
/// are.
struct Threads<F> {
    most: usize,
    take: F,
}

struct RawScored {
    rows: Vec<(usize, f32)>,
    pages_touched: u64,
    tasks: usize,
}

#[derive(Clone, Copy)]
struct ScheduledRow<'a> {
    out_idx: usize,
    region_key: usize,
    local_slot: usize,
    source: RowSource<'a>,
}

#[derive(Clone, Copy)]
struct ScoreCtx<'a> {
    view: StoreView<'a>,
    query: &'a [f32],
    dim: usize,
    row_bytes: usize,
}

/// Score the first of `parts` on this thread and each other on one of its own,
/// and count the pages of all, which follow each other in the store.
fn score_side_by_side<P: Send>(
    mut parts: impl Iterator<Item = P>,
    score: impl Fn(P) -> io::Result<PageCounter> + Sync,
) -> io::Result<PageCounter> {
    let score = &score;
    std::thread::scope(|scope| {
        let first = parts.next();
        let others: Vec<_> = parts.map(|part| scope.spawn(move || score(part))).collect();
        let mut pages = first.map_or_else(|| Ok(PageCounter::default()), score)?;
        for other in others {
            let part = other
                .join()
                .map_err(|_| io::Error::other("exact rerank worker panicked"))??;
            pages.merge(part);
        }
        Ok(pages)
    })
}

/// Scores one thread's rows and counts the pages they lie on.
struct RowScorer<'a> {
    ctx: ScoreCtx<'a>,
    batches: RowBatches<'a>,
    pages: PageCounter,
    /// A row that has to be read from its file first.
    scratch: Vec<u8>,
}

impl<'a> RowScorer<'a> {
    fn new(ctx: ScoreCtx<'a>) -> Self {
        Self {
            ctx,
            batches: RowBatches::new(ctx.query),
            pages: PageCounter::default(),
            scratch: Vec::new(),
        }
    }

    /// Score a row now or with later ones, and report it under `key`.
    #[inline]
    fn score(
        &mut self,
        key: usize,
        source: RowSource<'a>,
        local_slot: usize,
        mut scored: impl FnMut(usize, f32),
    ) -> io::Result<()> {
        if let Some(map_ptr) = source.mapped_ptr() {
            self.pages
                .touch_row(map_ptr, local_slot, self.ctx.row_bytes);
        }
        if let Some(row) = source.row(local_slot, self.ctx.dim) {
            self.batches.push(key, row, scored);
        } else {
            let score = source.read_and_score(local_slot, self.ctx.query, &mut self.scratch)?;
            scored(key, score);
        }
        Ok(())
    }

    fn finish(self, scored: impl FnMut(usize, f32)) -> PageCounter {
        self.batches.finish(scored);
        self.pages
    }
}

impl<'a> ScoreCtx<'a> {
    /// How many threads score `rows`: as many as have enough to do, or the
    /// fewer that could be had.
    fn task_count(
        self,
        rows: &[(usize, f32)],
        threads: Threads<impl FnOnce(usize) -> usize>,
    ) -> usize {
        let slots = || rows.iter().map(|&(slot, _)| slot);
        let span = match (slots().min(), slots().max()) {
            (Some(first), Some(last)) => last - first + 1,
            _ => 0,
        };
        let useful = useful_tasks(rows.len(), span, self.row_bytes, threads.most);
        (threads.take)(useful).clamp(1, useful)
    }

    fn collect_monotonic_rows(self, slots: &[usize]) -> Vec<(usize, f32)> {
        if self.view.dense {
            let valid = match slots.last() {
                None => 0,
                Some(&last) if last < self.view.total_len => slots.len(),
                Some(_) => slots.partition_point(|&slot| slot < self.view.total_len),
            };
            return slots[..valid].iter().map(|&slot| (slot, 0.0)).collect();
        }
        let mut rows = Vec::with_capacity(slots.len());
        let mut cursor = StoreCursor::new(self.view);
        for &slot in slots {
            if slot >= self.view.total_len {
                break;
            }
            if cursor.resolve_monotonic(slot).is_some() {
                rows.push((slot, 0.0));
            }
        }
        rows
    }

    fn score_monotonic_chunk(self, chunk: &mut [(usize, f32)]) -> io::Result<PageCounter> {
        let mut cursor = StoreCursor::new(self.view);
        let mut scorer = RowScorer::new(self);
        for at in 0..chunk.len() {
            let (source, local_slot) = cursor
                .resolve_monotonic(chunk[at].0)
                .ok_or_else(|| invalid("admitted exact row disappeared during scoring"))?;
            scorer.score(at, source, local_slot, |at, score| chunk[at].1 = score)?;
        }
        Ok(scorer.finish(|at, score| chunk[at].1 = score))
    }

    fn score_monotonic(
        self,
        slots: &[usize],
        threads: Threads<impl FnOnce(usize) -> usize>,
    ) -> io::Result<RawScored> {
        let mut rows = self.collect_monotonic_rows(slots);
        let tasks = self.task_count(&rows, threads);
        if rows.is_empty() {
            return Ok(RawScored {
                rows,
                pages_touched: 0,
                tasks,
            });
        }
        if tasks <= 1 {
            let pages = self.score_monotonic_chunk(&mut rows)?;
            return Ok(RawScored {
                rows,
                pages_touched: pages.count,
                tasks,
            });
        }
        let chunk_len = rows.len().div_ceil(tasks);
        let parts = rows.chunks_mut(chunk_len);
        let pages = score_side_by_side(parts, |part| self.score_monotonic_chunk(part))?;
        Ok(RawScored {
            rows,
            pages_touched: pages.count,
            tasks,
        })
    }

    /// Score rows in the order they are scheduled in, and report each under its
    /// place in the result.
    fn score_scheduled(
        self,
        scheduled: &[ScheduledRow<'a>],
        mut scored: impl FnMut(usize, f32),
    ) -> io::Result<PageCounter> {
        let mut scorer = RowScorer::new(self);
        for item in scheduled {
            scorer.score(item.out_idx, item.source, item.local_slot, &mut scored)?;
        }
        Ok(scorer.finish(scored))
    }

    fn score_unsorted(
        self,
        slots: &[usize],
        threads: Threads<impl FnOnce(usize) -> usize>,
    ) -> io::Result<RawScored> {
        let mut rows = Vec::with_capacity(slots.len());
        let mut scheduled = Vec::with_capacity(slots.len());
        let mut cursor = StoreCursor::new(self.view);
        for &slot in slots {
            if let Some((region_key, source, local_slot)) = cursor.resolve_any(slot) {
                let out_idx = rows.len();
                rows.push((slot, 0.0));
                scheduled.push(ScheduledRow {
                    out_idx,
                    region_key,
                    local_slot,
                    source,
                });
            }
        }
        scheduled.sort_unstable_by_key(|item| (item.region_key, item.local_slot, item.out_idx));
        let tasks = self.task_count(&rows, threads);
        if rows.is_empty() {
            return Ok(RawScored {
                rows,
                pages_touched: 0,
                tasks,
            });
        }
        if tasks <= 1 {
            let pages = self.score_scheduled(&scheduled, |at, score| rows[at].1 = score)?;
            return Ok(RawScored {
                rows,
                pages_touched: pages.count,
                tasks,
            });
        }
        let score_bits: Vec<AtomicU32> = (0..rows.len()).map(|_| AtomicU32::new(0)).collect();
        let chunk_len = scheduled.len().div_ceil(tasks);
        let pages = score_side_by_side(scheduled.chunks(chunk_len), |part| {
            self.score_scheduled(part, |at, score| {
                score_bits[at].store(score.to_bits(), Ordering::Relaxed);
            })
        })?;
        for (row, bits) in rows.iter_mut().zip(score_bits) {
            row.1 = f32::from_bits(bits.into_inner());
        }
        Ok(RawScored {
            rows,
            pages_touched: pages.count,
            tasks,
        })
    }
}

impl ExactVectorStore {
    pub(super) fn mapped_ptr(&self) -> Option<usize> {
        match &self.storage {
            Storage::Mapped { map, .. } => Some(map.as_ptr() as usize),
            _ => None,
        }
    }

    /// Score local slots by FP32 dot product, returning `(slot, score)` in
    /// request order. Callers own global-id routing and final ordering.
    pub fn score_slots(&self, query: &[f32], slots: &[usize]) -> io::Result<Vec<(usize, f32)>> {
        self.score_slots_profiled(query, slots, 1)
            .map(|result| result.rows)
    }

    /// The store's dimension, which `query` must match with finite values.
    fn check_query(&self, query: &[f32]) -> io::Result<usize> {
        let dim = self
            .dim()
            .ok_or_else(|| invalid("exact-vector store has no dimension"))?;
        if query.len() != dim {
            return Err(invalid(format!(
                "query dim {} does not match exact-vector dim {dim}",
                query.len()
            )));
        }
        if let Some((coordinate, value)) = query
            .iter()
            .copied()
            .enumerate()
            .find(|(_, v)| !v.is_finite())
        {
            return Err(invalid(format!(
                "query coordinate {coordinate} is not finite: {value}"
            )));
        }
        Ok(dim)
    }

    /// Score local slots after ordering reads by mmap page, using at most
    /// `parallelism` bounded worker lanes. Every individual dot product keeps
    /// the original scalar accumulation order, so scheduling does not change
    /// score bits. The result is restored to request order before return.
    pub fn score_slots_profiled(
        &self,
        query: &[f32],
        slots: &[usize],
        parallelism: usize,
    ) -> io::Result<ScoredSlots> {
        self.score_slots_on(query, slots, parallelism, |useful| useful)
    }

    /// [`Self::score_slots_profiled`] for a caller whose threads are shared:
    /// `take` is told how many of at most `most` threads the rows keep busy,
    /// just before they are scored, and returns how many of those it got.
    pub(crate) fn score_slots_on(
        &self,
        query: &[f32],
        slots: &[usize],
        most: usize,
        take: impl FnOnce(usize) -> usize,
    ) -> io::Result<ScoredSlots> {
        let dim = self.check_query(query)?;
        let row_bytes = dim
            .checked_mul(std::mem::size_of::<f32>())
            .ok_or_else(|| invalid("exact-vector row size overflow"))?;
        let ctx = ScoreCtx {
            view: StoreView::from_store(self),
            query,
            dim,
            row_bytes,
        };
        let threads = Threads { most, take };
        let raw = if ctx.view.distinct_maps && slots.is_sorted() {
            ctx.score_monotonic(slots, threads)?
        } else {
            ctx.score_unsorted(slots, threads)?
        };
        let logical_bytes = u64::try_from(raw.rows.len())
            .ok()
            .and_then(|count| count.checked_mul(row_bytes as u64))
            .ok_or_else(|| invalid("exact-vector logical byte count overflow"))?;
        Ok(ScoredSlots {
            rows: raw.rows,
            logical_bytes,
            pages_touched: raw.pages_touched,
            tasks: raw.tasks as u32,
        })
    }

    /// Whether a physical row has an FP32 vector. This is storage presence,
    /// not a live-document or authorization decision.
    pub fn contains_row(&self, slot: usize) -> bool {
        match &self.storage {
            Storage::Segmented(view) => view.contains_row(slot),
            Storage::Appended { base, delta } => {
                if slot < base.len() {
                    base.contains_row(slot)
                } else {
                    delta.contains_row(slot - base.len())
                }
            }
            _ => slot < self.len(),
        }
    }

    /// Whether every physical row in `0..self.len()` holds an FP32 vector
    /// without document-only segment gaps.
    pub fn is_dense(&self) -> bool {
        StoreView::from_store(self).dense
    }

    /// Return the first slot in non-decreasing `slots` that holds no FP32
    /// vector, or `None` when every requested slot is present.
    ///
    /// Requires `slots.is_sorted()`. Dense stores check only the final slot in
    /// `O(1)` (`O(log |slots|)` to locate an out-of-bounds suffix); sparse
    /// segmented stores advance a monotonic segment cursor in `O(|slots|)`.
    pub fn first_missing_sorted(&self, slots: &[usize]) -> Option<usize> {
        debug_assert!(
            slots.is_sorted(),
            "first_missing_sorted requires non-decreasing slots"
        );
        let view = StoreView::from_store(self);
        if view.dense {
            return if slots.last().is_none_or(|&last| last < view.total_len) {
                None
            } else {
                Some(slots[slots.partition_point(|&s| s < view.total_len)])
            };
        }
        let mut cursor = StoreCursor::new(view);
        slots
            .iter()
            .copied()
            .find(|&slot| cursor.resolve_monotonic(slot).is_none())
    }

    /// Retain only slots that hold an FP32 vector, preserving caller order.
    pub(crate) fn filter_present_slots(&self, mut slots: Vec<usize>) -> Vec<usize> {
        let view = StoreView::from_store(self);
        if view.dense {
            let len = view.total_len;
            slots.retain(|&slot| slot < len);
            return slots;
        }
        if slots.is_sorted() {
            let mut cursor = StoreCursor::new(view);
            slots.retain(|&slot| cursor.resolve_monotonic(slot).is_some());
            return slots;
        }
        slots.retain(|&slot| self.contains_row(slot));
        slots
    }

    /// Read all FP32 rows in [from, to) for sealing or reconstruction. Invalid
    /// ranges and short reads refuse the entire result instead of returning a
    /// partial range or synthesizing vector coordinates.
    pub fn row_values(&self, from: usize, to: usize) -> io::Result<Vec<f32>> {
        if from > to || to > self.len() {
            return Err(invalid("exact-vector row range is out of bounds"));
        }
        if from == to {
            return Ok(Vec::new());
        }
        let dim = self
            .dim()
            .ok_or_else(|| invalid("exact-vector store has no dimension"))?;
        Ok(match &self.storage {
            Storage::Segmented(view) => view.row_values(from, to)?,
            Storage::Building { values, .. } => values[from * dim..to * dim].to_vec(),
            Storage::Spilled { file, .. } => {
                let mut bytes = vec![0u8; (to - from) * dim * 4];
                file.read_exact_at(&mut bytes, (HEADER_BYTES + from * dim * 4) as u64)?;
                bytes
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .map(|b| f32::from_le_bytes(*b))
                    .collect()
            }
            Storage::Mapped { map, .. } => map
                [HEADER_BYTES + from * dim * 4..HEADER_BYTES + to * dim * 4]
                .as_chunks::<4>()
                .0
                .iter()
                .map(|bytes| f32::from_le_bytes(*bytes))
                .collect(),
            Storage::Appended { base, delta } => {
                let boundary = base.len();
                if to <= boundary {
                    base.row_values(from, to)?
                } else if from >= boundary {
                    delta.row_values(from - boundary, to - boundary)?
                } else {
                    let mut result = base.row_values(from, boundary)?;
                    result.extend(delta.row_values(0, to - boundary)?);
                    result
                }
            }
        })
    }
}
