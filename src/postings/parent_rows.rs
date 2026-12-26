//! Reverse lineage indexes: the rows of each lineage parent, so a
//! document's chunks are found at the cost of the rows returned rather
//! than a walk over every stored row.

use std::collections::HashMap;

use super::DocLineage;
use crate::heap_size::{allocated, buffer, hash_entry};

/// Per-row lineage of a heap store, with the rows of each parent kept
/// up to date as rows arrive. Rows only ever join at the end, so each
/// parent's list stays ascending.
#[derive(Debug, Default, PartialEq)]
pub(in crate::postings) struct LineageColumn {
    rows: Vec<Option<DocLineage>>,
    by_parent: HashMap<u64, Vec<u32>>,
}

impl LineageColumn {
    /// A column over lineages read back from disk, in slot order.
    pub(in crate::postings) fn from_rows(rows: Vec<Option<DocLineage>>) -> Self {
        let mut by_parent: HashMap<u64, Vec<u32>> = HashMap::new();
        for (slot, lineage) in rows.iter().enumerate() {
            if let Some(lineage) = lineage {
                by_parent
                    .entry(lineage.parent_id)
                    .or_default()
                    .push(slot as u32);
            }
        }
        Self { rows, by_parent }
    }

    /// Record `lineage` at `slot`, which must be past every slot set so
    /// far; skipped slots hold no lineage. Refuses a used or out-of-range
    /// slot and leaves the column unchanged.
    pub(in crate::postings) fn set(
        &mut self,
        slot: usize,
        lineage: Option<DocLineage>,
    ) -> Result<(), String> {
        if slot < self.rows.len() {
            return Err(format!("lineage slot {slot} already used"));
        }
        let row = u32::try_from(slot).map_err(|_| format!("lineage slot {slot} is past u32"))?;
        self.rows.resize_with(slot, || None);
        self.rows.push(lineage);
        if let Some(lineage) = lineage {
            self.by_parent
                .entry(lineage.parent_id)
                .or_default()
                .push(row);
        }
        Ok(())
    }

    /// The heap bytes of the rows and of the lists by parent, each counted
    /// as a list of its own with room for as many rows again.
    pub(in crate::postings) fn heap_bytes(&self) -> u64 {
        let parents = self.by_parent.len() as u64;
        crate::heap_size::vec_bytes(&self.rows)
            + parents * (hash_entry(size_of::<(u64, Vec<u32>)>()) + allocated(16))
            + buffer::<u32>(2 * self.rows.len().saturating_sub(4 * self.by_parent.len()))
    }

    pub(in crate::postings) fn get(&self, slot: usize) -> Option<DocLineage> {
        self.rows.get(slot).copied().flatten()
    }

    pub(in crate::postings) fn as_slice(&self) -> &[Option<DocLineage>] {
        &self.rows
    }

    /// The rows naming `parent`, ascending.
    pub(in crate::postings) fn parent_rows(&self, parent: u64) -> &[u32] {
        self.by_parent.get(&parent).map_or(&[], Vec::as_slice)
    }
}

/// The rows of each parent of a sealed part, built once from its
/// lineage section: parents sorted, each owning an ascending run of
/// rows.
#[derive(Debug, Default)]
pub(in crate::postings) struct ParentRows {
    parents: Vec<u64>,
    /// `starts[i]..starts[i + 1]` is parent `i`'s run in `rows`.
    starts: Vec<u32>,
    rows: Vec<u32>,
}

impl ParentRows {
    /// Index `slots` lineages read by `lineage`.
    pub(in crate::postings) fn build(
        slots: usize,
        lineage: impl Fn(u32) -> Option<DocLineage>,
    ) -> Self {
        let mut pairs: Vec<(u64, u32)> = (0..slots)
            .map(|slot| u32::try_from(slot).expect("a part slot fits in u32"))
            .filter_map(|row| lineage(row).map(|found| (found.parent_id, row)))
            .collect();
        pairs.sort_unstable();
        let mut index = Self::default();
        for (parent, row) in pairs {
            if index.parents.last() != Some(&parent) {
                index.parents.push(parent);
                index.starts.push(index.rows.len() as u32);
            }
            index.rows.push(row);
        }
        index.starts.push(index.rows.len() as u32);
        index
    }

    /// The rows naming `parent`, ascending.
    pub(in crate::postings) fn parent_rows(&self, parent: u64) -> &[u32] {
        match self.parents.binary_search(&parent) {
            Ok(i) => &self.rows[self.starts[i] as usize..self.starts[i + 1] as usize],
            Err(_) => &[],
        }
    }
}

#[cfg(test)]
#[path = "parent_rows_tests.rs"]
mod tests;
