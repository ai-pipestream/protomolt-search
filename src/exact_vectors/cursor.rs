//! Leaf storage cursors and monotonic mapped-page accounting for FP32 scoring.

use super::*;

#[derive(Clone, Copy)]
pub(super) enum RowSource<'a> {
    Building(&'a [f32]),
    Spilled(&'a File),
    Mapped(&'a [u8]),
}

impl<'a> RowSource<'a> {
    pub(super) fn from_leaf(store: &'a ExactVectorStore) -> Option<(usize, Self)> {
        match &store.storage {
            Storage::Building { dim, values } => {
                Some((dim.map_or(0, |d| values.len() / d), Self::Building(values)))
            }
            Storage::Spilled { file, rows, .. } => Some((*rows, Self::Spilled(file))),
            Storage::Mapped { map, rows, .. } => Some((*rows, Self::Mapped(map))),
            Storage::Segmented(_) | Storage::Appended { .. } => None,
        }
    }

    pub(super) fn mapped_ptr(self) -> Option<usize> {
        match self {
            Self::Mapped(map) => Some(map.as_ptr() as usize),
            Self::Building(_) | Self::Spilled(_) => None,
        }
    }

    pub(super) fn score(
        self,
        local_slot: usize,
        dim: usize,
        row_bytes: usize,
        query: &[f32],
        scratch: &mut Vec<u8>,
    ) -> io::Result<f32> {
        Ok(match self {
            Self::Building(values) => {
                let start = local_slot * dim;
                dot(&values[start..start + dim], query)
            }
            Self::Spilled(file) => {
                if scratch.len() != row_bytes {
                    scratch.resize(row_bytes, 0);
                }
                let offset = HEADER_BYTES as u64 + (local_slot as u64) * (row_bytes as u64);
                file.read_exact_at(scratch, offset)?;
                dot_bytes(scratch, query)
            }
            Self::Mapped(map) => {
                let start = HEADER_BYTES + local_slot * row_bytes;
                dot_mapped(&map[start..start + row_bytes], query)
            }
        })
    }
}

/// Distinct `(map_ptr, page)` accumulator over a stream grouped by `map_ptr`
/// with monotonically non-decreasing `local_slot` within each mapping.
#[derive(Clone, Copy, Default)]
pub(super) struct PageCounter {
    first: Option<(usize, usize)>,
    last: Option<(usize, usize)>,
    pub(super) count: u64,
}

impl PageCounter {
    pub(super) fn touch_row(&mut self, map_ptr: usize, local_slot: usize, row_bytes: usize) {
        let start = HEADER_BYTES + local_slot * row_bytes;
        let end = start + row_bytes - 1;
        let first_page = start / PAGE_BYTES;
        let last_page = end / PAGE_BYTES;
        if self.first.is_none() {
            self.first = Some((map_ptr, first_page));
        }
        match self.last {
            Some((prev_ptr, prev_last)) if prev_ptr == map_ptr && prev_last >= first_page => {
                self.count += last_page.saturating_sub(prev_last) as u64;
                self.last = Some((map_ptr, prev_last.max(last_page)));
            }
            _ => {
                self.count += (last_page - first_page + 1) as u64;
                self.last = Some((map_ptr, last_page));
            }
        }
    }

    pub(super) fn merge(&mut self, next: Self) {
        let Some((next_ptr, next_first)) = next.first else {
            return;
        };
        let Some((prev_ptr, prev_last)) = self.last else {
            *self = next;
            return;
        };
        let overlap = if prev_ptr == next_ptr && prev_last >= next_first {
            (prev_last - next_first + 1) as u64
        } else {
            0
        };
        self.count = self.count + next.count - overlap;
        self.last = next.last;
    }
}

#[derive(Clone, Copy)]
enum BaseView<'a> {
    Single { source: RowSource<'a> },
    Segmented(&'a segmented::SegmentedExact),
}

#[derive(Clone, Copy)]
pub(super) struct StoreView<'a> {
    base: BaseView<'a>,
    base_len: usize,
    delta: Option<RowSource<'a>>,
    pub(super) total_len: usize,
    pub(super) distinct_maps: bool,
    pub(super) dense: bool,
}

impl<'a> StoreView<'a> {
    pub(super) fn from_store(store: &'a ExactVectorStore) -> Self {
        if let Some((len, source)) = RowSource::from_leaf(store) {
            return Self {
                base: BaseView::Single { source },
                base_len: len,
                delta: None,
                total_len: len,
                distinct_maps: true,
                dense: true,
            };
        }
        match &store.storage {
            Storage::Segmented(seg) => Self {
                base: BaseView::Segmented(seg),
                base_len: seg.rows,
                delta: None,
                total_len: seg.rows,
                distinct_maps: seg.distinct_maps,
                dense: seg.dense,
            },
            Storage::Appended { base, delta } => {
                let mut view = Self::from_store(base);
                let (delta_len, delta_src) =
                    RowSource::from_leaf(delta).expect("append delta is a spilled leaf store");
                view.delta = Some(delta_src);
                view.total_len = view.base_len + delta_len;
                view
            }
            Storage::Building { .. } | Storage::Spilled { .. } | Storage::Mapped { .. } => {
                unreachable!("leaf variants handled by RowSource::from_leaf")
            }
        }
    }

    fn delta_region_key(self) -> usize {
        if !self.distinct_maps {
            return usize::MAX;
        }
        match self.base {
            BaseView::Single { .. } => 1,
            BaseView::Segmented(seg) => seg.parts.len(),
        }
    }
}

fn advance_part<'a>(
    parts: &'a [segmented::Part],
    part_idx: &mut usize,
    slot: usize,
) -> Option<&'a segmented::Part> {
    if *part_idx >= parts.len() {
        return None;
    }
    if slot >= parts[*part_idx].end {
        *part_idx += 1;
        if *part_idx < parts.len() && slot >= parts[*part_idx].end {
            *part_idx += parts[*part_idx..].partition_point(|part| part.end <= slot);
        }
    }
    parts.get(*part_idx).filter(|part| part.base <= slot)
}

pub(super) struct StoreCursor<'a> {
    view: StoreView<'a>,
    part_idx: usize,
}

impl<'a> StoreCursor<'a> {
    pub(super) fn new(view: StoreView<'a>) -> Self {
        Self { view, part_idx: 0 }
    }

    pub(super) fn resolve_monotonic(&mut self, slot: usize) -> Option<(RowSource<'a>, usize)> {
        if slot >= self.view.total_len {
            return None;
        }
        if slot >= self.view.base_len {
            return self.view.delta.map(|src| (src, slot - self.view.base_len));
        }
        match self.view.base {
            BaseView::Single { source } => Some((source, slot)),
            BaseView::Segmented(seg) => {
                let part = advance_part(&seg.parts, &mut self.part_idx, slot)?;
                let store = part.store.as_deref()?;
                let (_, source) = RowSource::from_leaf(store)?;
                Some((source, slot - part.base))
            }
        }
    }

    pub(super) fn resolve_any(&mut self, slot: usize) -> Option<(usize, RowSource<'a>, usize)> {
        if slot >= self.view.total_len {
            return None;
        }
        if slot >= self.view.base_len {
            let source = self.view.delta?;
            return Some((
                self.view.delta_region_key(),
                source,
                slot - self.view.base_len,
            ));
        }
        match self.view.base {
            BaseView::Single { source } => {
                let region = if self.view.distinct_maps {
                    0
                } else {
                    source.mapped_ptr().unwrap_or(usize::MAX)
                };
                Some((region, source, slot))
            }
            BaseView::Segmented(seg) => {
                let idx = match seg.parts.get(self.part_idx) {
                    Some(part) if part.base <= slot && slot < part.end => self.part_idx,
                    _ => {
                        let found = seg.part_index(slot)?;
                        self.part_idx = found;
                        found
                    }
                };
                let part = &seg.parts[idx];
                let store = part.store.as_deref()?;
                let (_, source) = RowSource::from_leaf(store)?;
                let region = if self.view.distinct_maps {
                    idx
                } else {
                    source.mapped_ptr().unwrap_or(usize::MAX)
                };
                Some((region, source, slot - part.base))
            }
        }
    }
}
