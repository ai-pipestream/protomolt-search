//! Which rows of a shard went away, and when, as far back as is kept.

use std::collections::VecDeque;

/// The most rows remembered. A request asks only about the time between its
/// own two passes, and an answer names at most this many ids.
const KEPT: usize = 4096;

/// The changes that removed rows or numbered them anew. Appends are none.
#[derive(Default)]
pub(crate) struct RowsHistory {
    /// Counts every such change.
    revision: u64,
    /// The rows retired since this revision are all in `retired`.
    complete_since: u64,
    /// The revision that retired a row, and the row's id; oldest first.
    retired: VecDeque<(u64, u64)>,
}

impl RowsHistory {
    pub(super) fn revision(&self) -> u64 {
        self.revision
    }

    /// A change after which no earlier row id can be relied on. False when
    /// the count has run out.
    pub(super) fn renumber(&mut self) -> bool {
        let Some(next) = self.revision.checked_add(1) else {
            return false;
        };
        self.revision = next;
        self.complete_since = next;
        self.retired.clear();
        true
    }

    /// A change that took `ids` out and left every other row as it was.
    /// False when the count has run out.
    pub(super) fn retire(&mut self, ids: impl IntoIterator<Item = u64>) -> bool {
        let Some(next) = self.revision.checked_add(1) else {
            return false;
        };
        self.revision = next;
        for id in ids {
            self.retired.push_back((next, id));
            if self.retired.len() > KEPT {
                if let Some((lost, _)) = self.retired.pop_front() {
                    self.complete_since = lost;
                }
            }
        }
        true
    }

    /// The rows retired after `revision`, or none when more may have changed
    /// than is remembered.
    pub(super) fn retired_since(&self, revision: u64) -> Option<Vec<u64>> {
        if revision < self.complete_since || revision > self.revision {
            return None;
        }
        let from = self.retired.partition_point(|(at, _)| *at <= revision);
        Some(self.retired.range(from..).map(|(_, id)| *id).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_the_rows_retired_after_a_revision() {
        let mut history = RowsHistory::default();
        assert_eq!(history.retired_since(0), Some(vec![]));
        assert!(history.retire([7, 3]));
        assert!(history.retire([9]));
        assert_eq!(history.revision(), 2);
        assert_eq!(history.retired_since(0), Some(vec![7, 3, 9]));
        assert_eq!(history.retired_since(1), Some(vec![9]));
        assert_eq!(history.retired_since(2), Some(vec![]));
        assert_eq!(history.retired_since(3), None, "a revision it never had");
    }

    #[test]
    fn a_renumbering_forgets_everything_before_it() {
        let mut history = RowsHistory::default();
        assert!(history.retire([7]));
        assert!(history.renumber());
        assert!(history.retire([1]));
        assert_eq!(history.retired_since(0), None);
        assert_eq!(history.retired_since(1), None);
        assert_eq!(history.retired_since(2), Some(vec![1]));
    }

    #[test]
    fn says_so_when_a_change_is_only_partly_remembered() {
        let mut history = RowsHistory::default();
        assert!(history.retire([1, 2]));
        assert!(history.retire(10..10 + KEPT as u64 - 1));
        // Row 1 fell out, so what revision 1 retired is no longer whole.
        assert_eq!(history.retired_since(0), None);
        assert_eq!(history.retired_since(1).unwrap().len(), KEPT - 1);
        assert!(history.retire(0..KEPT as u64 + 1));
        assert_eq!(history.retired_since(2), None);
        assert_eq!(history.retired_since(3), Some(vec![]));
    }

    #[test]
    fn a_count_that_ran_out_is_refused() {
        let mut history = RowsHistory {
            revision: u64::MAX,
            ..Default::default()
        };
        assert!(!history.renumber());
        assert!(!history.retire([1]));
        assert_eq!(history.retired_since(u64::MAX), Some(vec![]));
    }
}
