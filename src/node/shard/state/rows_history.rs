//! Which rows of a shard went away, and when, as far back as is kept.

use std::collections::VecDeque;

/// The most memory one shard's history takes: 262,144 rows retired one at a
/// time, or one change that retired many rows out of 33 million.
const KEPT_BYTES: usize = 4 << 20;
/// What one row retired by itself takes: its revision and its id.
const ROW_BYTES: usize = std::mem::size_of::<(u64, u64)>();

/// The rows one change retired, a bit each, from row `first_word * 64` on.
struct RetiredBits {
    revision: u64,
    first_word: u64,
    words: Vec<u64>,
}

impl RetiredBits {
    fn bytes_of(words: u64) -> u64 {
        words
            .saturating_mul(8)
            .saturating_add(std::mem::size_of::<Self>() as u64)
    }

    fn bytes(&self) -> usize {
        Self::bytes_of(self.words.len() as u64) as usize
    }

    fn ids(&self) -> impl Iterator<Item = u64> + '_ {
        (self.first_word..)
            .zip(&self.words)
            .flat_map(|(at, word)| (0..64).map(move |bit| (at * 64 + bit, word >> bit & 1 != 0)))
            .filter_map(|(id, retired)| retired.then_some(id))
    }
}

/// The changes that removed rows or numbered them anew. Appends are none.
#[derive(Default)]
pub(crate) struct RowsHistory {
    /// Counts every such change.
    revision: u64,
    /// The rows retired since this revision are all in `rows` and `bits`.
    complete_since: u64,
    /// The revision that retired a row, and the row's id; oldest first.
    rows: VecDeque<(u64, u64)>,
    /// The changes that take less memory as bits; oldest first.
    bits: VecDeque<RetiredBits>,
    bytes: usize,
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
        *self = Self {
            revision: next,
            complete_since: next,
            ..Self::default()
        };
        true
    }

    /// A change that took `ids` out and left every other row as it was.
    /// False when the count has run out.
    pub(super) fn retire(&mut self, ids: &[u64]) -> bool {
        let Some(next) = self.revision.checked_add(1) else {
            return false;
        };
        self.revision = next;
        let (Some(first), Some(last)) = (ids.iter().min(), ids.iter().max()) else {
            return true;
        };
        let (first_word, last_word) = (first / 64, last / 64);
        let as_rows = ids.len().saturating_mul(ROW_BYTES);
        let as_bits = RetiredBits::bytes_of(last_word - first_word + 1);
        if as_rows.min(usize::try_from(as_bits).unwrap_or(usize::MAX)) > KEPT_BYTES {
            // It would push out everything, itself included.
            self.forget_before(next);
        } else if (as_rows as u64) <= as_bits {
            self.make_room_for(as_rows);
            grow_within(&mut self.rows, ids.len(), KEPT_BYTES / ROW_BYTES);
            self.rows.extend(ids.iter().map(|id| (next, *id)));
            self.bytes += as_rows;
        } else {
            let mut words = vec![0u64; (last_word - first_word + 1) as usize];
            for id in ids {
                words[(id / 64 - first_word) as usize] |= 1 << (id % 64);
            }
            let bits = RetiredBits {
                revision: next,
                first_word,
                words,
            };
            self.make_room_for(bits.bytes());
            let most = KEPT_BYTES / RetiredBits::bytes_of(1) as usize;
            grow_within(&mut self.bits, 1, most);
            self.bytes += bits.bytes();
            self.bits.push_back(bits);
        }
        true
    }

    /// Forget the oldest changes until one of `bytes` fits.
    fn make_room_for(&mut self, bytes: usize) {
        while self.bytes + bytes > KEPT_BYTES {
            self.forget_oldest();
        }
    }

    fn forget_before(&mut self, revision: u64) {
        self.rows.clear();
        self.bits.clear();
        self.bytes = 0;
        self.complete_since = revision;
    }

    fn forget_oldest(&mut self) {
        let bits = self.bits.front().map(|bits| bits.revision);
        let row = self.rows.front().map(|(revision, _)| *revision);
        let bits_first = bits.is_some_and(|bits| row.is_none_or(|row| bits < row));
        let (freed, lost) = if bits_first {
            let gone = self.bits.pop_front().expect("a front was read");
            (gone.bytes(), gone.revision)
        } else if let Some((revision, _)) = self.rows.pop_front() {
            (ROW_BYTES, revision)
        } else {
            (self.bytes, self.revision)
        };
        self.bytes -= freed;
        self.complete_since = lost;
    }

    /// The rows retired after `revision`, or none when more may have changed
    /// than is remembered.
    pub(super) fn retired_since(
        &self,
        revision: u64,
    ) -> Option<impl Iterator<Item = u64> + use<'_>> {
        if revision < self.complete_since || revision > self.revision {
            return None;
        }
        let rows = self.rows.partition_point(|(at, _)| *at <= revision);
        let bits = self.bits.partition_point(|bits| bits.revision <= revision);
        let rows = self.rows.range(rows..).map(|(_, id)| *id);
        Some(rows.chain(self.bits.range(bits..).flat_map(RetiredBits::ids)))
    }
}

/// Room for `more` entries in a queue that never holds over `most`. Left to
/// itself a full queue doubles, past what its entries may ever take.
fn grow_within<T>(queue: &mut VecDeque<T>, more: usize, most: usize) {
    let needed = queue.len() + more;
    if needed > queue.capacity() {
        let room = needed.max(queue.capacity() * 2).min(most.max(needed));
        queue.reserve_exact(room - queue.len());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn since(history: &RowsHistory, revision: u64) -> Option<Vec<u64>> {
        history.retired_since(revision).map(Iterator::collect)
    }

    #[test]
    fn names_the_rows_retired_after_a_revision() {
        let mut history = RowsHistory::default();
        assert_eq!(since(&history, 0), Some(vec![]));
        assert!(history.retire(&[7, 3000]));
        assert!(history.retire(&[9]));
        assert_eq!(history.revision(), 2);
        assert_eq!(since(&history, 0), Some(vec![7, 3000, 9]));
        assert_eq!(since(&history, 1), Some(vec![9]));
        assert_eq!(since(&history, 2), Some(vec![]));
        assert_eq!(since(&history, 3), None, "a revision it never had");
    }

    #[test]
    fn a_renumbering_forgets_everything_before_it() {
        let mut history = RowsHistory::default();
        assert!(history.retire(&[7]));
        assert!(history.renumber());
        assert!(history.retire(&[1]));
        assert_eq!(since(&history, 0), None);
        assert_eq!(since(&history, 1), None);
        assert_eq!(since(&history, 2), Some(vec![1]));
    }

    #[test]
    fn a_bulk_change_takes_a_bit_a_row_and_leaves_earlier_versions_whole() {
        let mut history = RowsHistory::default();
        assert!(history.retire(&[5]));
        let bulk: Vec<u64> = (1_000_100..3_000_100).collect();
        assert!(history.retire(&bulk));
        assert!(history.bytes < 300_000, "{} bytes", history.bytes);
        assert_eq!(since(&history, 1), Some(bulk));
        assert_eq!(since(&history, 0).unwrap().len(), 2_000_001);
        assert_eq!(since(&history, 2), Some(vec![]));
    }

    #[test]
    fn says_so_when_a_change_is_only_partly_remembered() {
        let mut history = RowsHistory::default();
        let kept = KEPT_BYTES / ROW_BYTES;
        // Rows this far apart take less memory by themselves than as bits.
        let apart = |rows: std::ops::Range<usize>| -> Vec<u64> {
            rows.map(|row| row as u64 * 1024).collect()
        };
        assert!(history.retire(&apart(0..2)));
        assert!(history.retire(&apart(2..kept + 1)));
        // Row 0 fell out, so what revision 1 retired is no longer whole.
        assert_eq!(since(&history, 0), None);
        assert_eq!(since(&history, 1).unwrap().len(), kept - 1);
        assert!(history.bytes <= KEPT_BYTES);
        assert!(history.retire(&apart(0..kept + 1)));
        assert_eq!(since(&history, 2), None);
        assert_eq!(since(&history, 3), Some(vec![]));
        assert_eq!(history.bytes, 0);
    }

    /// Deletes that come one at a time are kept as rows, wherever they fall.
    #[test]
    fn keeps_as_many_single_deletes_as_its_memory_holds_rows() {
        let mut history = RowsHistory::default();
        let kept = KEPT_BYTES / ROW_BYTES;
        for row in 0..kept as u64 {
            assert!(history.retire(&[row]));
        }
        assert_eq!(history.bytes, KEPT_BYTES);
        assert_eq!(since(&history, 0).unwrap().len(), kept);
        assert!(history.retire(&[0]));
        assert_eq!(since(&history, 0), None);
        assert_eq!(since(&history, 1).unwrap().len(), kept);
    }

    /// The queue itself takes no more than the history may, however its rows
    /// came: past that it forgets, and does not grow.
    #[test]
    fn a_full_history_takes_the_memory_it_was_given() {
        let kept = KEPT_BYTES / ROW_BYTES;
        let apart = |rows: std::ops::Range<usize>| -> Vec<u64> {
            rows.map(|row| row as u64 * 1024).collect()
        };
        for first in [1, 3 * kept / 4] {
            let mut history = RowsHistory::default();
            assert!(history.retire(&apart(0..first)));
            for row in 0..kept as u64 + 10 {
                assert!(history.retire(&[row]));
            }
            assert_eq!(history.bytes, KEPT_BYTES);
            assert_eq!(history.rows.capacity(), kept, "after {first} rows at once");
        }
    }

    #[test]
    fn the_oldest_change_is_forgotten_first_in_either_form() {
        let mut history = RowsHistory::default();
        let bulk: Vec<u64> = (0..12_000_000).collect();
        assert!(history.retire(&bulk));
        assert!(history.retire(&[1]));
        assert!(history.retire(&bulk));
        assert!(history.retire(&bulk));
        assert_eq!(since(&history, 0), None);
        assert_eq!(since(&history, 1).unwrap().len(), 24_000_001);
        assert!(history.bytes <= KEPT_BYTES);
    }

    #[test]
    fn a_count_that_ran_out_is_refused() {
        let mut history = RowsHistory {
            revision: u64::MAX,
            ..Default::default()
        };
        assert!(!history.renumber());
        assert!(!history.retire(&[1]));
        assert_eq!(since(&history, u64::MAX), Some(vec![]));
    }
}
