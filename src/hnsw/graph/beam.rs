//! One layer's beam: the request, the floor gate, and the patience window
//! the plain and the filter-aware layer searches share.

use crate::hnsw::counters;
use crate::vector::Mask;

use super::ranked::{Kept, Results};
use super::{
    FloorPrune, Hook, LinkCells, Locks, Patience, Scored, Scratch, Settle, Suspended, View, Walk,
};

/// So many expansions in a row without a new row say that a group is closed.
const MIN_BARREN: u32 = 16;
/// How many rows a walk keeps in view on its way back from the graph's entry.
const CLIMB_BEAM: usize = 100;

/// One layer search: the query, the beam, and what steers it.
#[derive(Clone, Copy)]
pub(in crate::hnsw) struct LayerSearch<'a> {
    pub(in crate::hnsw) q: &'a [f32],
    pub(in crate::hnsw) ef: usize,
    pub(in crate::hnsw) layer: usize,
    /// Rows that may enter the results; `None` allows every row.
    pub(in crate::hnsw) allow: Option<Mask<'a>>,
    pub(in crate::hnsw) patience: Patience,
    pub(in crate::hnsw) floor_prune: FloorPrune,
    /// Go on from the graph's entry when the links run out before the walk
    /// has reached it.
    pub(in crate::hnsw) start_over: bool,
    /// What the beam does when it ends and has not settled; `None` keeps it
    /// as wide as `ef` says. Not with patience, which ends a walk early
    /// instead.
    pub(in crate::hnsw) settle: Option<Settle>,
    /// The per-node locks while a parallel build writes the links.
    pub(in crate::hnsw) locks: Option<&'a Locks>,
}

/// Hop-to-hop saturation of the tracked window: the full beam, or a `top_k`
/// window narrower than it.
struct Saturation {
    patience: Patience,
    use_top_k: bool,
    window: usize,
    min_survived: usize,
    /// Nodes that entered the tracked window during the current expansion.
    added: Vec<u32>,
    top: Results,
    consecutive: u32,
    /// The current expansion counts toward patience.
    counting: bool,
    /// Members the tracked window lost during the current expansion.
    lost: usize,
}

impl Saturation {
    fn new(patience: Patience, ef: usize, scratch: &mut Scratch) -> Self {
        let use_top_k = patience.enabled() && patience.top_k > 0 && patience.top_k < ef;
        let window = if use_top_k { patience.top_k } else { ef };
        let mut added = std::mem::take(&mut scratch.patience_added);
        let mut top = std::mem::take(&mut scratch.patience_top);
        added.clear();
        top.clear();
        Self {
            patience,
            use_top_k,
            window,
            min_survived: patience.min_survived(window),
            added,
            top,
            consecutive: 0,
            counting: false,
            lost: 0,
        }
    }

    /// Offer an entry point to the `top_k` window.
    #[inline]
    fn seed(&mut self, entry: Scored) {
        if self.use_top_k {
            self.top.keep(self.window, entry);
        }
    }

    #[inline]
    fn exhausted(&self) -> bool {
        self.patience.enabled() && self.consecutive >= self.patience.hops
    }

    /// Open an expansion and decide whether it counts toward patience.
    #[inline]
    fn begin_hop(&mut self, beam_full: bool, allowed_scored: usize) {
        self.counting = self.patience.enabled()
            && beam_full
            && allowed_scored >= self.patience.ascent_gate
            && (!self.use_top_k || self.top.len() >= self.window);
        if self.counting {
            self.added.clear();
        }
        self.lost = 0;
    }

    /// Keep `scored`, which [`View::offer`] let past the beam's worst, in
    /// the result beam of `ef` and offer it to the tracked window, counting
    /// the window members it displaced.
    #[inline]
    fn admit(&mut self, res: &mut Results, ef: usize, scored: Scored) {
        let kept = res.keep(ef, scored);
        debug_assert!(kept.entered(), "the beam turned an admitted row away");
        if let Kept::Replaced(evicted) = kept {
            if !self.use_top_k {
                self.displace(evicted, scored);
            }
        }
        if self.use_top_k {
            if let Kept::Replaced(evicted) = self.top.keep(self.window, scored) {
                self.displace(evicted, scored);
            }
        }
    }

    /// `scored` took `evicted`'s place in the tracked window: while the
    /// expansion counts, a member that was there when it opened is lost.
    #[inline]
    fn displace(&mut self, evicted: Scored, scored: Scored) {
        if self.counting {
            if !self.added.contains(&evicted.node) {
                self.lost += 1;
            }
            self.added.push(scored.node);
        }
    }

    #[inline]
    fn end_hop(&mut self) {
        if !self.patience.enabled() {
            return;
        }
        if self.counting && self.window.saturating_sub(self.lost) >= self.min_survived {
            self.consecutive += 1;
        } else {
            self.consecutive = 0;
        }
    }
}

/// What the beam does with its best pending candidate.
pub(super) enum Gate {
    Expand,
    /// Pruned against the floor: take the next candidate.
    Skip,
    /// The search is over with this outcome.
    End(Walk),
}

/// The phase of an opportunistic walk past its deterministic end: the
/// candidates the deterministic walk pruned, and the expansions left.
struct Opportunistic {
    hops_left: usize,
    /// Pruned candidates at or above the hook's candidate floor.
    deferred: Vec<Scored>,
    /// The deterministic walk has ended and these candidates are walked.
    switched: bool,
}

/// How far a walk has come, and by which way.
#[derive(Clone, Copy, Default)]
pub(super) struct Course {
    allowed_scored: usize,
    /// Set out again from the entry.
    started_over: bool,
    /// Set out again, with no row expanded since that meets the floor.
    climbing: bool,
    /// Expansions since the walk last set out, and how many of the last ones
    /// in a row led to no row the walk had not seen.
    expanded: u32,
    barren: u32,
}

/// The running state of one layer search.
pub(super) struct Beam {
    ef: usize,
    prune: FloorPrune,
    /// Record every allowed row scored in `Scratch::scored_allowed`.
    record: bool,
    pruned_by_floor: bool,
    course: Course,
    /// Remember what a wider beam would need ([`Scratch::found`]).
    remember: bool,
    saturation: Saturation,
    opportunistic: Option<Opportunistic>,
}

impl Beam {
    /// A beam of `ef` over a scratch that [`Scratch::begin`] has reset.
    pub(super) fn new(
        ef: usize,
        patience: Patience,
        prune: FloorPrune,
        record: bool,
        scratch: &mut Scratch,
    ) -> Self {
        let opportunistic = prune
            .opportunistic_hops
            .filter(|_| prune.enabled)
            .map(|hops_left| {
                let mut deferred = std::mem::take(&mut scratch.deferred);
                deferred.clear();
                Opportunistic {
                    hops_left,
                    deferred,
                    switched: false,
                }
            });
        Self {
            ef,
            prune,
            record,
            pruned_by_floor: false,
            course: Course::default(),
            remember: false,
            saturation: Saturation::new(patience, ef, scratch),
            opportunistic,
        }
    }

    /// Count `n` allowed rows an earlier, narrower walk already scored.
    pub(super) fn count_scored(&mut self, n: usize) {
        self.course.allowed_scored += n;
    }

    /// Take up a suspended walk's opportunistic phase in a scratch
    /// [`Scratch::begin`] has just reset: mark the rows it reached and go
    /// on past its deterministic end. False when it kept nothing to walk.
    pub(super) fn resume<H: Hook>(
        &mut self,
        suspended: Suspended,
        scratch: &mut Scratch,
        hook: &mut H,
    ) -> bool {
        scratch.restore_visited(&suspended.visited);
        let mut deferred = std::mem::take(&mut scratch.deferred);
        deferred.clear();
        deferred.extend(suspended.deferred);
        self.opportunistic = Some(Opportunistic {
            hops_left: suspended.hops_left,
            deferred,
            switched: false,
        });
        self.switch(scratch, hook)
    }

    /// The deterministic walk has ended and the walk goes on past it.
    #[inline]
    fn switched(&self) -> bool {
        self.opportunistic.as_ref().is_some_and(|o| o.switched)
    }

    /// Go on past the end of the deterministic walk: its results stay the
    /// deterministic answer, `hook` is told, and the candidates it pruned
    /// are queued. False when the walk is not opportunistic, has already
    /// gone past it, or pruned nothing worth walking, and when it defers
    /// the phase: then the phase is left in `Scratch::suspended`.
    pub(super) fn switch<H: Hook>(&mut self, scratch: &mut Scratch, hook: &mut H) -> bool {
        let Some(phase) = self.opportunistic.as_mut() else {
            return false;
        };
        if phase.switched || phase.deferred.is_empty() {
            return false;
        }
        if self.prune.defer_opportunistic {
            scratch.suspended = Some(Suspended {
                deferred: std::mem::take(&mut phase.deferred),
                hops_left: phase.hops_left,
                visited: scratch.visited_marks(),
                aware: self.record,
            });
            return false;
        }
        phase.switched = true;
        let mut late = std::mem::take(&mut scratch.late_buffer);
        late.clear();
        scratch.late = Some(late);
        hook.opportunistic();
        for item in phase.deferred.drain(..) {
            scratch.cand.push(item);
        }
        true
    }

    /// Remember what a wider beam would need.
    pub(super) fn remember(mut self) -> Self {
        self.remember = true;
        self
    }

    pub(super) fn course(&self) -> Course {
        self.course
    }

    /// Go on where a paused walk had come to.
    pub(super) fn follow(mut self, course: Course) -> Self {
        self.course = course;
        self
    }

    pub(super) fn width(&self) -> usize {
        self.ef
    }

    pub(super) fn widen_to(&mut self, width: usize) {
        self.ef = self.ef.max(width);
    }

    pub(super) fn is_full(&self, scratch: &Scratch) -> bool {
        scratch.res.len() >= self.ef
    }

    /// The floor pruned a candidate, or the walk is past its deterministic
    /// end: running out of candidates then says nothing about the graph.
    pub(super) fn cut_short(&self) -> bool {
        self.pruned_by_floor || self.switched()
    }

    /// The walk sets out again from the graph's entry, far from the query.
    /// A full beam leaves it no room to climb, so what the beam turns away
    /// stays a candidate, and is walked while it is among the best
    /// [`CLIMB_BEAM`] met since. Until a row meets the floor, the floor
    /// prunes nothing.
    /// Patience starts anew.
    pub(super) fn climb(&mut self) {
        self.course.started_over = true;
        self.course.climbing = true;
        (self.course.expanded, self.course.barren) = (0, 0);
        self.saturation.consecutive = 0;
    }

    /// A walk that has set out again and is in a closed group once more, the
    /// entry's own: go on to the way out, however far from the query, and
    /// climb from there. False when the walk has not set out again.
    pub(super) fn climb_on(&mut self, scratch: &mut Scratch) -> bool {
        if self.course.started_over {
            (self.course.expanded, self.course.barren) = (0, 0);
            scratch.climbed.clear();
        }
        self.course.started_over
    }

    /// The expansion under way led to `new` rows the walk had not seen.
    #[inline]
    pub(super) fn reached(&mut self, new: usize) {
        self.course.expanded += 1;
        self.course.barren = if new == 0 { self.course.barren + 1 } else { 0 };
    }

    /// Whether the walk's last expansions all led only to rows it had seen:
    /// a walk among all the graph's rows meets new ones to its end, one in a
    /// closed group has soon seen them all.
    pub(super) fn led_nowhere(&self) -> bool {
        self.course.barren >= MIN_BARREN.max(self.course.expanded / 10)
    }

    /// Open the expansion of a candidate [`View::gate`] let through.
    #[inline]
    pub(super) fn begin_hop(&mut self, scratch: &mut Scratch) {
        let beam_full = scratch.res.len() >= self.ef;
        self.saturation.begin_hop(
            beam_full && !self.course.climbing,
            self.course.allowed_scored,
        );
        if self.remember {
            scratch.found.begin_hop();
        }
    }

    #[inline]
    pub(super) fn end_hop(&mut self) {
        self.saturation.end_hop();
    }

    /// Hand the buffers back to `scratch` and settle the outcome: a
    /// completed search that pruned against the floor reports it. A walk
    /// that went past its deterministic end reports how that end came (it
    /// completed after pruning), even when its hook stopped it later: the
    /// stop cut only the opportunistic phase.
    pub(super) fn finish(self, outcome: Walk, scratch: &mut Scratch) -> Walk {
        scratch.patience_added = self.saturation.added;
        scratch.patience_top = self.saturation.top;
        let switched = self.opportunistic.is_some_and(|phase| {
            scratch.deferred = phase.deferred;
            phase.switched
        });
        if switched {
            return Walk::FloorPruned;
        }
        if outcome == Walk::Completed && self.pruned_by_floor {
            Walk::FloorPruned
        } else {
            outcome
        }
    }
}

impl<L: LinkCells + ?Sized> View<'_, L> {
    /// Seed the heaps with the already scored `entries`. Every entry is a
    /// candidate; only the ones `allow` admits are reported and kept.
    pub(super) fn seed_beam<H: Hook>(
        &self,
        beam: &mut Beam,
        entries: &[Scored],
        allow: Option<Mask<'_>>,
        scratch: &mut Scratch,
        hook: &mut H,
    ) {
        for &e in entries {
            if !scratch.visit(e.node) {
                continue;
            }
            scratch.cand.push(e);
            if allow.is_none_or(|a| a.test(e.node as usize)) {
                beam.course.allowed_scored += 1;
                hook.scored(e.node, e.score, self.row(e.node));
                if beam.record {
                    scratch.scored_allowed.push(e);
                }
                if beam.remember {
                    scratch.found.enter(e);
                }
                scratch.res.keep(beam.ef, e);
                beam.saturation.seed(e);
            }
        }
    }

    /// True once the floor gate is open and `item` is provably below the
    /// hook's current floor.
    #[inline]
    fn floor_prunes<H: Hook>(&self, beam: &Beam, item: Scored, hook: &H) -> bool {
        beam.prune.enabled
            && !beam.course.climbing
            && beam.course.allowed_scored >= beam.prune.gate
            && self.under_floor(beam, item, hook)
    }

    /// True when `item` is provably below the hook's current floor.
    #[inline]
    fn under_floor<H: Hook>(&self, beam: &Beam, item: Scored, hook: &H) -> bool {
        self.below_floor(
            item.node,
            item.score,
            hook.current_floor(),
            beam.prune.slack_per_norm,
        )
    }

    /// True when `item` is provably below the hook's candidate floor, the
    /// lowest an opportunistic walk keeps.
    #[inline]
    fn below_candidate_floor<H: Hook>(&self, beam: &Beam, item: Scored, hook: &H) -> bool {
        self.below_floor(
            item.node,
            item.score,
            hook.candidate_floor(),
            beam.prune.slack_per_norm,
        )
    }

    /// The floor pruned `item`: an opportunistic walk keeps it for the walk
    /// past its deterministic end unless it is below the candidate floor.
    #[inline]
    fn prune<H: Hook>(&self, beam: &mut Beam, item: Scored, hook: &H) {
        beam.pruned_by_floor = true;
        if beam.opportunistic.is_some() && !self.below_candidate_floor(beam, item, hook) {
            if let Some(phase) = beam.opportunistic.as_mut() {
                phase.deferred.push(item);
            }
        }
    }

    /// Past the deterministic end: skip a candidate below the candidate
    /// floor, stop when the expansions run out, and otherwise expand it.
    /// Neither the full beam nor patience stops it: the beam is the
    /// deterministic answer, which this phase never changes, and every
    /// candidate here is one the deterministic walk would not expand.
    #[inline]
    fn opportunistic_gate<H: Hook>(&self, beam: &mut Beam, c: Scored, hook: &H) -> Gate {
        if self.below_candidate_floor(beam, c, hook) {
            return Gate::Skip;
        }
        match beam.opportunistic.as_mut() {
            Some(phase) if phase.hops_left > 0 => {
                phase.hops_left -= 1;
                Gate::Expand
            }
            _ => Gate::End(Walk::Completed),
        }
    }

    /// Decide what the beam does with `c`, its best pending candidate: stop
    /// when a full beam already beats it, skip it when the floor prunes it,
    /// stop when patience has run out, and otherwise expand it.
    #[inline]
    pub(super) fn gate<H: Hook>(
        &self,
        beam: &mut Beam,
        c: Scored,
        scratch: &Scratch,
        hook: &H,
    ) -> Gate {
        if beam.switched() {
            return self.opportunistic_gate(beam, c, hook);
        }
        if scratch.res.len() >= beam.ef {
            let worst = scratch.res.worst().map_or(f32::NEG_INFINITY, |w| w.score);
            if c.score < worst {
                let climbs = beam.course.started_over && scratch.climbed.has_room(CLIMB_BEAM, c);
                return if climbs {
                    Gate::Expand
                } else {
                    Gate::End(Walk::Completed)
                };
            }
        }
        if beam.course.climbing && !self.under_floor(beam, c, hook) {
            beam.course.climbing = false;
        }
        if self.floor_prunes(beam, c, hook) {
            self.prune(beam, c, hook);
            return Gate::Skip;
        }
        if beam.saturation.exhausted() {
            return Gate::End(Walk::Patience);
        }
        Gate::Expand
    }

    /// Take one scored neighbor into the beam. `allowed` rows are reported
    /// to the hook and may enter the results; the others only route.
    #[inline]
    pub(super) fn offer<H: Hook>(
        &self,
        beam: &mut Beam,
        scored: Scored,
        allowed: bool,
        scratch: &mut Scratch,
        hook: &mut H,
    ) {
        if allowed {
            beam.course.allowed_scored += 1;
            hook.scored(scored.node, scored.score, self.row(scored.node));
            if beam.record {
                scratch.scored_allowed.push(scored);
            }
        }
        if beam.switched() {
            if allowed {
                if let Some(late) = scratch.late.as_mut() {
                    late.push(scored);
                }
            }
            if !self.below_candidate_floor(beam, scored, hook) {
                scratch.cand.push(scored);
            }
            return;
        }
        if beam.course.started_over {
            scratch.climbed.keep(CLIMB_BEAM, scored);
        }
        let full = scratch.res.len() >= beam.ef;
        let worst = scratch.res.worst().map_or(f32::NEG_INFINITY, |w| w.score);
        if !full || scored.score > worst {
            if self.floor_prunes(beam, scored, hook) {
                counters::count(counters::OFFER_PRUNES, 1);
                self.prune(beam, scored, hook);
                return;
            }
            counters::count(counters::PUSHES, 1);
            scratch.cand.push(scored);
            if allowed {
                counters::count(counters::ADMITS, 1);
                if beam.remember {
                    scratch.found.enter(scored);
                }
                beam.saturation.admit(&mut scratch.res, beam.ef, scored);
            }
        } else if beam.course.started_over {
            scratch.cand.push(scored);
            if beam.remember && allowed {
                scratch.found.take_back(scored);
            }
        } else if beam.remember {
            scratch.found.turn_away(scored);
        }
    }
}
