//! The best parents among the chunks a collapse scan has found.

use std::collections::HashMap;

/// A selection runs for one better parent in this many kept, so that single
/// ones that trickle in do not each cost one.
const KEPT_PER_NEW: usize = 64;

/// The best score of every parent that may be among the best `keep`.
pub(super) struct BestParents {
    keep: usize,
    best: HashMap<u64, f32>,
    /// The parents that came in or got better since the last selection.
    new: usize,
    floor: Option<f32>,
    /// The scores of one selection.
    scores: Vec<f32>,
}

impl BestParents {
    /// `keep` is at least 1.
    pub(super) fn new(keep: usize) -> Self {
        assert!(keep > 0, "the best of no parents");
        Self {
            keep,
            best: HashMap::new(),
            new: 0,
            floor: None,
            scores: Vec::new(),
        }
    }

    /// The lowest score at which the answer lists a chunk, going by these
    /// parents alone: one step under the best chunk of the last of them, as
    /// the coordinator puts it. `None` until there are as many as are kept.
    pub(super) fn floor(&self) -> Option<f32> {
        self.floor
    }

    /// Count a chunk of `parent` in.
    pub(super) fn add(&mut self, parent: u64, score: f32) {
        if self.floor.is_some_and(|floor| score <= floor) {
            return;
        }
        let best = self.best.entry(parent).or_insert(f32::NEG_INFINITY);
        if score > *best {
            *best = score;
            self.new += 1;
        }
    }

    /// Raise the floor when enough parents came in or got better.
    pub(super) fn select(&mut self) {
        let due = match self.floor {
            Some(_) => self.new.saturating_mul(KEPT_PER_NEW) >= self.keep,
            None => self.best.len() >= self.keep,
        };
        if !due {
            return;
        }
        self.new = 0;
        self.scores.clear();
        self.scores.extend(self.best.values());
        let last = self.keep - 1;
        let (_, &mut last, _) = self
            .scores
            .select_nth_unstable_by(last, |a, b| b.total_cmp(a));
        self.best.retain(|_, best| *best >= last);
        self.floor = Some(last.next_down());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The floor by its definition, over all chunks that came in.
    fn floor_of(chunks: &[(u64, f32)], keep: usize) -> Option<f32> {
        let mut parents: Vec<u64> = chunks.iter().map(|chunk| chunk.0).collect();
        parents.sort_unstable();
        parents.dedup();
        let best = |parent: &u64| {
            let of = chunks.iter().filter(|chunk| chunk.0 == *parent);
            of.map(|chunk| chunk.1).fold(f32::NEG_INFINITY, f32::max)
        };
        let mut scores: Vec<f32> = parents.iter().map(best).collect();
        scores.sort_by(|a, b| b.total_cmp(a));
        scores.get(keep - 1).map(|last| last.next_down())
    }

    #[test]
    fn many_chunks_of_few_parents_give_no_floor() {
        let mut best = BestParents::new(3);
        for score in 0..1000 {
            best.add(score % 2, score as f32);
        }
        best.select();
        assert_eq!(best.floor(), None);
        best.add(2, -5.0);
        best.select();
        assert_eq!(best.floor(), Some((-5.0f32).next_down()));
    }

    /// With few parents kept every change is worth a selection, so the floor
    /// is that of the definition after each batch.
    #[test]
    fn the_floor_is_one_step_under_the_last_kept_parents_best_chunk() {
        let chunks: Vec<(u64, f32)> = (0..2000u64)
            .map(|i| (i * 7919 % 97, ((i * 104_729) % 1009) as f32 / 500.0 - 1.0))
            .collect();
        for keep in [1, 2, 40, 64, 97, 98] {
            let mut best = BestParents::new(keep);
            for (at, batch) in chunks.chunks(50).enumerate() {
                for &(parent, score) in batch {
                    best.add(parent, score);
                }
                best.select();
                let so_far = &chunks[..chunks.len().min((at + 1) * 50)];
                let due = floor_of(so_far, keep);
                if keep <= KEPT_PER_NEW {
                    assert_eq!(best.floor(), due, "keep {keep}, batch {at}");
                } else {
                    assert!(best.floor() <= due, "keep {keep}, batch {at}");
                }
                assert!(best.floor().is_none() || best.best.len() < 98);
            }
        }
    }

    /// A selection waits for enough new parents, and never lowers the floor.
    #[test]
    fn a_few_better_parents_wait_for_the_next_selection() {
        let mut best = BestParents::new(128);
        for parent in 0..128 {
            best.add(parent, 1.0);
        }
        best.select();
        let floor = best.floor();
        assert_eq!(floor, Some(1.0f32.next_down()));
        best.add(200, 2.0);
        best.select();
        assert_eq!(best.new, 1, "one in 128 is not enough");
        for parent in 201..328 {
            best.add(parent, 2.0);
        }
        best.select();
        assert_eq!(best.floor(), Some(2.0f32.next_down()));
        assert_eq!(best.best.len(), 128, "the others are forgotten");
    }
}
