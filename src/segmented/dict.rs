//! Global dictionaries over the parts' local ordinals.

use super::*;

/// One column's global dictionary over the sealed parts and the tail.
#[derive(Debug, Default)]
pub(super) struct UnionDict {
    /// Values in global ordinal order: the byte-sorted union of the
    /// sealed parts first, then the tail's values that none of them had,
    /// in the order the tail met them.
    pub(super) values: Vec<String>,
    /// How many leading `values` are the sorted sealed union.
    pub(super) sorted_len: usize,
    pub(super) index: HashMap<String, u32>,
    /// Per sealed part: local ordinal → global ordinal.
    pub(super) remaps: Vec<Vec<u32>>,
    /// The frozen part's local ordinal → global ordinal: the tail remap
    /// as it stood when a seal froze that tail.
    pub(super) frozen_remap: Vec<u32>,
    /// Tail local ordinal → global ordinal, grown by `sync_tail`.
    pub(super) tail_remap: Vec<u32>,
}

/// Which part of the shard a local ordinal or document id belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Source {
    Sealed(usize),
    Frozen,
    Tail,
}

impl UnionDict {
    pub(super) fn build(parts: &[&[String]]) -> Self {
        let mut non_empty = parts
            .iter()
            .enumerate()
            .filter(|(_, part)| !part.is_empty());
        let Some((only_idx, only_part)) = non_empty.next() else {
            return UnionDict {
                remaps: vec![Vec::new(); parts.len()],
                ..UnionDict::default()
            };
        };
        if non_empty.next().is_none() && is_strictly_sorted(only_part) {
            return Self::build_single_sorted(parts.len(), only_idx, only_part);
        }
        Self::merge_parts(parts)
    }

    fn build_single_sorted(part_count: usize, only_idx: usize, part: &[String]) -> Self {
        let n = part.len();
        let values = part.to_vec();
        let mut index = HashMap::with_capacity(n);
        for (i, v) in values.iter().enumerate() {
            index.insert(v.clone(), i as u32);
        }
        let mut remaps = vec![Vec::new(); part_count];
        remaps[only_idx] = (0..n as u32).collect();
        UnionDict {
            sorted_len: n,
            values,
            index,
            remaps,
            frozen_remap: Vec::new(),
            tail_remap: Vec::new(),
        }
    }

    fn merge_parts<'a>(parts: &[&'a [String]]) -> Self {
        use std::cmp::Reverse;
        use std::collections::BinaryHeap;

        let orders: Vec<Option<Vec<usize>>> =
            parts.iter().map(|part| sorted_part_order(part)).collect();
        let at = |part_idx: usize, pos: usize| -> (usize, &'a str) {
            let elem_idx = orders[part_idx].as_ref().map_or(pos, |o| o[pos]);
            (elem_idx, parts[part_idx][elem_idx].as_str())
        };
        let mut heap: BinaryHeap<(Reverse<&'a str>, usize, usize, usize)> =
            BinaryHeap::with_capacity(parts.len());
        for (part_idx, part) in parts.iter().enumerate() {
            if !part.is_empty() {
                let (elem_idx, val) = at(part_idx, 0);
                heap.push((Reverse(val), part_idx, 0, elem_idx));
            }
        }

        let cap = parts.iter().map(|p| p.len()).max().unwrap_or(0);
        let mut values = Vec::with_capacity(cap);
        let mut index = HashMap::with_capacity(cap);
        let mut remaps: Vec<Vec<u32>> = parts.iter().map(|p| vec![0; p.len()]).collect();

        while let Some(&(Reverse(val), _, _, _)) = heap.peek() {
            let ord = values.len() as u32;
            while heap.peek().is_some_and(|&(Reverse(v), _, _, _)| v == val) {
                let (_, p_idx, p_pos, e_idx) = heap.pop().unwrap();
                remaps[p_idx][e_idx] = ord;
                if p_pos + 1 < parts[p_idx].len() {
                    let (next_elem, next_val) = at(p_idx, p_pos + 1);
                    heap.push((Reverse(next_val), p_idx, p_pos + 1, next_elem));
                }
            }
            let owned = val.to_owned();
            index.insert(owned.clone(), ord);
            values.push(owned);
        }

        UnionDict {
            sorted_len: values.len(),
            values,
            index,
            remaps,
            frozen_remap: Vec::new(),
            tail_remap: Vec::new(),
        }
    }

    /// The tail is now the frozen part: its remap moves over whole and a
    /// fresh tail starts with none.
    pub(super) fn freeze_tail(&mut self) {
        self.frozen_remap = std::mem::take(&mut self.tail_remap);
    }

    /// Extend the tail remap for tail ordinals seen since the last sync.
    pub(super) fn sync_tail(&mut self, tail_values: &[String]) {
        for value in &tail_values[self.tail_remap.len()..] {
            let ord = match self.index.get(value) {
                Some(&ord) => ord,
                None => {
                    let ord = self.values.len() as u32;
                    self.values.push(value.clone());
                    self.index.insert(value.clone(), ord);
                    ord
                }
            };
            self.tail_remap.push(ord);
        }
    }

    pub(super) fn sorted(&self) -> bool {
        self.values.len() == self.sorted_len
    }

    pub(super) fn ord_of(&self, value: &str) -> Option<u32> {
        self.index.get(value).copied()
    }

    pub(super) fn to_global(&self, source: Source, local: u32) -> Option<u32> {
        let remap = match source {
            Source::Sealed(i) => &self.remaps[i],
            Source::Frozen => &self.frozen_remap,
            Source::Tail => &self.tail_remap,
        };
        remap.get(local as usize).copied()
    }
}

fn is_strictly_sorted(part: &[String]) -> bool {
    part.windows(2).all(|w| w[0] < w[1])
}

/// Permutation ordering `part` in non-decreasing byte order when `part` is not
/// already strictly sorted (for legacy first-seen files or unsorted fixtures).
fn sorted_part_order(part: &[String]) -> Option<Vec<usize>> {
    if is_strictly_sorted(part) {
        return None;
    }
    let mut order: Vec<usize> = (0..part.len()).collect();
    order.sort_unstable_by(|&a, &b| part[a].cmp(&part[b]));
    Some(order)
}

/// Per part: the reverse key maps a routed read needs, cached so a
/// per-document lookup is an index, not a search.
#[derive(Debug, Default)]
pub(super) struct KeyReverse {
    /// Per part (sealed parts, then the frozen part at `parts`, then the
    /// tail at `parts + 1`): global key ordinal → local key ordinal,
    /// `u32::MAX` when absent. Sealed tables hold `dict.sorted_len` slots;
    /// any ordinal at or past a table's length is absent in that part.
    pub(super) per_part: Vec<Vec<u32>>,
    /// Count of `dict.tail_remap` entries already applied to the tail slot.
    pub(super) tail_synced: usize,
}

impl KeyReverse {
    /// Build sealed reverse tables of length `dict.sorted_len`, plus empty
    /// slots for the frozen part and the mutable tail.
    pub(super) fn build_sealed(dict: &UnionDict) -> Self {
        debug_assert_eq!(dict.values.len(), dict.sorted_len);
        let n = dict.sorted_len;
        let mut per_part = Vec::with_capacity(dict.remaps.len() + 2);
        for remap in &dict.remaps {
            let mut reverse = vec![u32::MAX; n];
            for (local, &global) in remap.iter().enumerate() {
                reverse[global as usize] = local as u32;
            }
            per_part.push(reverse);
        }
        per_part.push(Vec::new());
        per_part.push(Vec::new());
        KeyReverse {
            per_part,
            tail_synced: 0,
        }
    }

    /// Apply any newly appended `dict.tail_remap` entries to the tail reverse
    /// vector without touching sealed or frozen reverse tables.
    pub(super) fn sync_tail(&mut self, dict: &UnionDict) {
        let target = dict.tail_remap.len();
        debug_assert!(target >= self.tail_synced);
        if target == self.tail_synced {
            return;
        }
        let tail_rev = self
            .per_part
            .last_mut()
            .expect("KeyReverse always holds a tail slot");
        if dict.values.len() > tail_rev.len() {
            tail_rev.resize(dict.values.len(), u32::MAX);
        }
        for local in self.tail_synced..target {
            tail_rev[dict.tail_remap[local] as usize] = local as u32;
        }
        self.tail_synced = target;
    }

    /// Move the tail reverse table into the frozen slot at `parts` in `O(1)`.
    pub(super) fn freeze_tail(&mut self, parts: usize) {
        debug_assert_eq!(self.per_part.len(), parts + 2);
        self.per_part[parts] = std::mem::take(&mut self.per_part[parts + 1]);
        self.tail_synced = 0;
    }
}
