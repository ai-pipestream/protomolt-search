//! Widening a beam that has not settled. A walk that has found what there
//! is meets few of its best rows late; one still finding them when its beam
//! is done stopped too soon, as happens to a query unlike the indexed rows,
//! whose best rows lie far from each other. Such a walk goes on with twice
//! the beam from where it is, and is looked at again. It may also pause
//! there, and go on once it is known what a row has to score to matter.

use super::beam::{Beam, Course, LayerSearch};
use super::ranked::{Frontier, Key, Results};
use super::scratch::Scratch;
use super::visited::Marks;
use super::{Hook, LinkCells, Patience, Scored, SearchStats, Unsettled, View, Walk};

/// More than this many of a hundred best rows found in the second half of a
/// walk's expansions, and the walk has not settled.
const LATE_PERCENT: usize = 8;
/// How often one walk doubles its beam at most.
const MAX_DOUBLINGS: u32 = 4;

/// What a walk that may widen remembers.
#[derive(Clone, Default)]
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

    /// Whether a row found in the second half of the expansions scores at
    /// least `bar`.
    fn late_from(&self, bar: f32) -> bool {
        let half = self.before_hop.len() / 2;
        let from = self.before_hop.get(half).map_or(0, |&n| n as usize);
        let late = &self.entered[from..];
        late.iter().any(|row| row.scored().score >= bar)
    }

    fn bytes(&self) -> usize {
        use std::mem::size_of;
        (self.entered.capacity() + self.taken_back.capacity()) * size_of::<Key>()
            + self.before_hop.capacity() * size_of::<u32>()
            + self.turned_away.capacity() * size_of::<Scored>()
    }
}

/// A walk that ended unsettled and paused: all it needs to go on, on
/// whichever thread, over the graph as it was.
pub(in crate::hnsw) struct PausedWalk {
    ef: usize,
    doublings: u32,
    course: Course,
    found: Found,
    cand: Frontier,
    res: Results,
    climbed: Results,
    visited: Marks,
}

impl PausedWalk {
    /// The traversal score of every allowed row the walk scored.
    pub(in crate::hnsw) fn scores(&self) -> impl Iterator<Item = f32> + '_ {
        let entered = self.found.entered.iter().map(|key| key.scored().score);
        entered.chain(self.found.turned_away.iter().map(|row| row.score))
    }

    /// The memory it holds.
    pub(in crate::hnsw) fn bytes(&self) -> usize {
        self.found.bytes()
            + self.cand.bytes()
            + self.res.bytes()
            + self.climbed.bytes()
            + self.visited.bytes()
    }
}

impl<L: LinkCells + ?Sized> View<'_, L> {
    /// At the end of a walk with a full beam: when it has not settled and
    /// may go on, double the beam, take back what the narrower one turned
    /// away, `next` (the candidate it would not expand) included, and go on.
    /// False when the walk is over: it has settled, may not widen, pauses,
    /// or was ended by the floor.
    pub(super) fn widen(
        &self,
        beam: &mut Beam,
        search: &LayerSearch<'_>,
        next: Option<Scored>,
        scratch: &mut Scratch,
        stats: &mut SearchStats,
    ) -> bool {
        let Some(settle) = search.settle else {
            return false;
        };
        if beam.cut_short() || !beam.is_full(scratch) {
            return false;
        }
        if let Unsettled::Deepen(width) = settle.otherwise {
            // The whole walk doubles as often past its width as a walk of
            // that width from the start: the first beam's doublings under
            // it do not count.
            let past = (beam.width() / width.max(1)).checked_ilog2().unwrap_or(0);
            stats.doublings = stats.doublings.min(past);
            if beam.width() < width {
                beam.widen_to(width);
                if let Some(next) = next {
                    scratch.cand.push(next);
                }
                scratch.refill(beam.width(), search.allow);
                return true;
            }
        }
        let best = settle.rows.min(scratch.res.len());
        let Some(last) = scratch.res.nth_best(best, &mut scratch.ranks) else {
            return false;
        };
        let settled = scratch.found.late(last) * 100 <= best * LATE_PERCENT;
        if settled || stats.doublings == MAX_DOUBLINGS {
            // A first beam that settled, or may not double again, goes on
            // deeper once it is told: it is settled for the first depth's
            // rows only, however wide it grew.
            if let Unsettled::PauseFull(_) = settle.otherwise {
                scratch.pause(beam, next, stats.doublings);
            }
            return false;
        }
        match settle.otherwise {
            Unsettled::WidenFrom(bar) if !scratch.found.late_from(bar) => return false,
            Unsettled::Widen
            | Unsettled::WidenFrom(_)
            | Unsettled::Deepen(_)
            | Unsettled::PauseFull(_) => {}
            Unsettled::Pause => {
                scratch.pause(beam, next, stats.doublings);
                return false;
            }
        }
        stats.doublings += 1;
        beam.widen_to(beam.width() * 2);
        if let Some(next) = next {
            scratch.cand.push(next);
        }
        scratch.refill(beam.width(), search.allow);
        true
    }

    /// Go on with a walk that `search` paused, as `search.settle` says now.
    /// `stats` counts the rows scored from here on, and every doubling.
    pub(super) fn go_on<H: Hook>(
        &self,
        search: &LayerSearch<'_>,
        paused: PausedWalk,
        scratch: &mut Scratch,
        hook: &mut H,
        stats: &mut SearchStats,
    ) -> Walk {
        scratch.begin(self.n());
        scratch.restore_visited(&paused.visited);
        scratch.found = paused.found;
        scratch.cand = paused.cand;
        scratch.res = paused.res;
        scratch.climbed = paused.climbed;
        stats.doublings = paused.doublings;
        let mut beam = Beam::new(paused.ef, Patience::OFF, search.floor_prune, false, scratch)
            .remember()
            .follow(paused.course);
        if !self.widen(&mut beam, search, None, scratch, stats) {
            return beam.finish(Walk::Completed, scratch);
        }
        self.run_layer(search, beam, scratch, hook, stats)
    }
}

impl Scratch {
    /// Set the walk aside in `paused`, as copies no larger than what is in
    /// them. Its results are not left behind: the hook has them.
    fn pause(&mut self, beam: &Beam, next: Option<Scored>, doublings: u32) {
        if let Some(next) = next {
            self.cand.push(next);
        }
        self.paused = Some(PausedWalk {
            ef: beam.width(),
            doublings,
            course: beam.course(),
            found: self.found.clone(),
            cand: self.cand.clone(),
            res: self.res.clone(),
            climbed: self.climbed.clone(),
            visited: self.visited_marks(),
        });
        self.found.clear();
        self.cand.clear();
        self.res.clear();
        self.climbed.clear();
    }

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
