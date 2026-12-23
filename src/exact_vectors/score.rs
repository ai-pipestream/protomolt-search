//! FP32 scoring and row reads.

use std::sync::atomic::{AtomicU32, Ordering};

use super::cursor::{PageCounter, RowSource, StoreCursor, StoreView};
use super::*;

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

impl<'a> ScoreCtx<'a> {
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
        let mut pages = PageCounter::default();
        let mut scratch = Vec::new();
        for (slot, score_out) in chunk {
            let (source, local_slot) = cursor
                .resolve_monotonic(*slot)
                .ok_or_else(|| invalid("admitted exact row disappeared during scoring"))?;
            if let Some(map_ptr) = source.mapped_ptr() {
                pages.touch_row(map_ptr, local_slot, self.row_bytes);
            }
            *score_out = source.score(
                local_slot,
                self.dim,
                self.row_bytes,
                self.query,
                &mut scratch,
            )?;
        }
        Ok(pages)
    }

    fn score_monotonic(self, slots: &[usize], parallelism: usize) -> io::Result<RawScored> {
        let mut rows = self.collect_monotonic_rows(slots);
        let tasks = rerank_task_count(rows.len(), parallelism);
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
        let pages = std::thread::scope(|scope| -> io::Result<PageCounter> {
            let handles: Vec<_> = rows
                .chunks_mut(chunk_len)
                .map(|part| scope.spawn(move || self.score_monotonic_chunk(part)))
                .collect();
            let mut merged = PageCounter::default();
            for handle in handles {
                let worker_pages = handle
                    .join()
                    .map_err(|_| io::Error::other("exact rerank worker panicked"))??;
                merged.merge(worker_pages);
            }
            Ok(merged)
        })?;
        Ok(RawScored {
            rows,
            pages_touched: pages.count,
            tasks,
        })
    }

    fn score_scheduled_serial(
        self,
        scheduled: &[ScheduledRow<'a>],
        rows: &mut [(usize, f32)],
    ) -> io::Result<PageCounter> {
        let mut pages = PageCounter::default();
        let mut scratch = Vec::new();
        for item in scheduled {
            if let Some(map_ptr) = item.source.mapped_ptr() {
                pages.touch_row(map_ptr, item.local_slot, self.row_bytes);
            }
            rows[item.out_idx].1 = item.source.score(
                item.local_slot,
                self.dim,
                self.row_bytes,
                self.query,
                &mut scratch,
            )?;
        }
        Ok(pages)
    }

    fn score_scheduled_chunk(
        self,
        chunk: &[ScheduledRow<'a>],
        score_bits: &[AtomicU32],
    ) -> io::Result<PageCounter> {
        let mut pages = PageCounter::default();
        let mut scratch = Vec::new();
        for item in chunk {
            if let Some(map_ptr) = item.source.mapped_ptr() {
                pages.touch_row(map_ptr, item.local_slot, self.row_bytes);
            }
            let score = item.source.score(
                item.local_slot,
                self.dim,
                self.row_bytes,
                self.query,
                &mut scratch,
            )?;
            score_bits[item.out_idx].store(score.to_bits(), Ordering::Relaxed);
        }
        Ok(pages)
    }

    fn score_unsorted(self, slots: &[usize], parallelism: usize) -> io::Result<RawScored> {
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
        let tasks = rerank_task_count(rows.len(), parallelism);
        if rows.is_empty() {
            return Ok(RawScored {
                rows,
                pages_touched: 0,
                tasks,
            });
        }
        scheduled.sort_unstable_by_key(|item| (item.region_key, item.local_slot, item.out_idx));
        if tasks <= 1 {
            let pages = self.score_scheduled_serial(&scheduled, &mut rows)?;
            return Ok(RawScored {
                rows,
                pages_touched: pages.count,
                tasks,
            });
        }
        let score_bits: Vec<AtomicU32> = (0..rows.len()).map(|_| AtomicU32::new(0)).collect();
        let score_bits_ref = score_bits.as_slice();
        let chunk_len = scheduled.len().div_ceil(tasks);
        let pages = std::thread::scope(|scope| -> io::Result<PageCounter> {
            let handles: Vec<_> = scheduled
                .chunks(chunk_len)
                .map(|part| scope.spawn(move || self.score_scheduled_chunk(part, score_bits_ref)))
                .collect();
            let mut merged = PageCounter::default();
            for handle in handles {
                let worker_pages = handle
                    .join()
                    .map_err(|_| io::Error::other("exact rerank worker panicked"))??;
                merged.merge(worker_pages);
            }
            Ok(merged)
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
        let raw = if ctx.view.distinct_maps && slots.is_sorted() {
            ctx.score_monotonic(slots, parallelism)?
        } else {
            ctx.score_unsorted(slots, parallelism)?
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
