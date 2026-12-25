//! Widening a beam that has not settled. A walk that has found what there
//! is meets few of its best rows late; one still finding them when its beam
//! is done stopped too soon, as happens to a query unlike the indexed rows,
//! whose best rows lie far from each other. Such a walk goes on with twice
//! the beam from where it is, and is looked at again.

use super::beam::{Beam, LayerSearch};
use super::ranked::Key;
use super::scratch::Scratch;
use super::{LinkCells, Scored, SearchStats, View};

/// More than this many of a hundred best rows found in the second half of a
/// walk's expansions, and the walk has not settled.
const LATE_PERCENT: usize = 8;
/// How often one walk doubles its beam at most.
const MAX_DOUBLINGS: u32 = 4;

/// What a walk that may widen remembers.
#[derive(Default)]
pub(super) struct Found {
    /// Every row that entered the results, in the order they did.
    entered: Vec<Key>,
    /// How many had when each expansion began.
    before_hop: Vec<u32>,
    /// The scored rows the full beam turned away, neither results nor
    /// candidates.
    turned_away: Vec<Scored>,
    /// Rows turned away that became candidates since.
    taken_back: Vec<Key>,
}

impl Found {
    pub(super) fn clear(&mut self) {
        self.entered.clear();
        self.before_hop.clear();
        self.turned_away.clear();
        self.taken_back.clear();
    }

    #[inline]
    pub(super) fn begin_hop(&mut self) {
        self.before_hop.push(self.entered.len() as u32);
    }

    #[inline]
    pub(super) fn enter(&mut self, row: Scored) {
        self.entered.push(Key::of(row));
    }

    /// A row the full beam turned away that is a candidate all the same.
    #[inline]
    pub(super) fn take_back(&mut self, row: Scored) {
        self.taken_back.push(Key::of(row));
    }

    #[inline]
    pub(super) fn turn_away(&mut self, row: Scored) {
        self.turned_away.push(row);
    }

    /// How many rows at or above `last` were found in the second half of
    /// the expansions.
    fn late(&self, last: Key) -> usize {
        let half = self.before_hop.len() / 2;
        let from = self.before_hop.get(half).map_or(0, |&n| n as usize);
        self.entered[from..]
            .iter()
            .filter(|&&row| row >= last)
            .count()
    }
}

impl<L: LinkCells + ?Sized> View<'_, L> {
    /// At the end of a walk with a full beam: when it has not settled,
    /// double the beam, take back what the narrower one turned away, `next`
    /// (the candidate it would not expand) included, and go on. False when
    /// the walk is over: it has settled, may not widen, or was ended by the
    /// floor.
    pub(super) fn widen(
        &self,
        beam: &mut Beam,
        search: &LayerSearch<'_>,
        next: Option<Scored>,
        scratch: &mut Scratch,
        stats: &mut SearchStats,
    ) -> bool {
        let Some(best) = search.settle else {
            return false;
        };
        if stats.doublings == MAX_DOUBLINGS || beam.cut_short() || !beam.is_full(scratch) {
            return false;
        }
        let best = best.min(scratch.res.len());
        let Some(last) = scratch.res.nth_best(best, &mut scratch.ranks) else {
            return false;
        };
        if scratch.found.late(last) * 100 <= best * LATE_PERCENT {
            return false;
        }
        stats.doublings += 1;
        beam.double();
        if let Some(next) = next {
            scratch.cand.push(next);
        }
        scratch.refill(beam.width(), search.allow);
        true
    }
}

impl Scratch {
    /// Choose the best `ef` of every allowed row scored so far, and make
    /// candidates of the rows turned away that a beam of `ef` has room for.
    fn refill(&mut self, ef: usize, allow: Option<crate::vector::Mask<'_>>) {
        let allowed = |row: &Scored| allow.is_none_or(|a| a.test(row.node as usize));
        self.res.clear();
        let back = self.found.turned_away.iter().filter(|row| allowed(row));
        let kept = self.found.entered.iter().chain(&self.found.taken_back);
        for row in kept.map(|key| key.scored()).chain(back.copied()) {
            self.res.keep(ef, row);
        }
        let worst = self.res.worst().filter(|_| self.res.len() >= ef);
        let (cand, taken_back) = (&mut self.cand, &mut self.found.taken_back);
        self.found.turned_away.retain(|&row| {
            if worst.is_some_and(|worst| row < worst) {
                return true;
            }
            cand.push(row);
            if allowed(&row) {
                taken_back.push(Key::of(row));
            }
            false
        });
    }
}
