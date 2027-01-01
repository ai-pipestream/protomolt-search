//! The query walk: a greedy descent through the upper layers, then a beam
//! at layer 0.

use super::beam::LayerSearch;
use super::search_layer::AwareSearch;
use super::{
    Filter, Hook, LinkCells, Route, Scored, Scratch, SearchStats, Settle, Steering, Unsettled,
    View, Walk, NO_NODE,
};
use crate::vector::Mask;

/// The fields of [`Filter::Aware`].
#[derive(Clone, Copy)]
struct AwareFilter<'a> {
    allow: Mask<'a>,
    allowed: usize,
    route: Option<Route>,
    budget: Option<u64>,
}

/// Where a narrower unfiltered walk stopped: its `results` (best first) and
/// its work, which a widened walk carries on.
pub(in crate::hnsw) struct Frontier<'a> {
    pub(in crate::hnsw) results: &'a [Scored],
    pub(in crate::hnsw) stats: &'a mut SearchStats,
}

impl<L: LinkCells + ?Sized> View<'_, L> {
    /// Paper Algorithm 5: descend greedily from the entry to layer 1, then
    /// a beam of `ef` at layer 0, steered by `filter`, `patience`, and
    /// `floor_prune`. Results best first.
    pub fn walk<H: Hook>(
        &self,
        q: &[f32],
        ef: usize,
        steering: Steering<'_>,
        scratch: &mut Scratch,
        hook: &mut H,
    ) -> (Vec<Scored>, SearchStats, Walk) {
        let Steering {
            filter,
            patience,
            floor_prune,
            settle,
        } = steering;
        let mut stats = SearchStats::default();
        if self.entry == NO_NODE {
            return (Vec::new(), stats, Walk::Completed);
        }
        let ep = self.descend(q, scratch, &mut stats);
        scratch.walked_plain = false;
        let mut search = LayerSearch {
            q,
            ef,
            layer: 0,
            allow: None,
            patience,
            floor_prune,
            start_over: true,
            settle,
            locks: None,
        };
        let walk = match filter {
            Filter::None => self.search_layer(&search, &[ep], scratch, hook, &mut stats),
            Filter::Plain(allow) => {
                search.allow = Some(allow);
                self.search_layer(&search, &[ep], scratch, hook, &mut stats)
            }
            Filter::Aware {
                allow,
                allowed,
                route,
                budget,
            } => {
                let aware = AwareFilter {
                    allow,
                    allowed,
                    route,
                    budget,
                };
                return self.walk_aware(&search, aware, ep, scratch, hook, stats);
            }
        };
        (scratch.drain_results(), stats, walk)
    }

    /// Widen the last unfiltered walk on `scratch` to a beam of `ef`, from
    /// where it stopped (`from`).
    pub(in crate::hnsw) fn widen_walk<H: Hook>(
        &self,
        q: &[f32],
        ef: usize,
        steering: Steering<'_>,
        from: Frontier<'_>,
        scratch: &mut Scratch,
        hook: &mut H,
    ) -> (Vec<Scored>, Walk) {
        let Frontier { results, stats } = from;
        let search = LayerSearch {
            q,
            ef,
            layer: 0,
            allow: None,
            patience: steering.patience,
            floor_prune: steering.floor_prune,
            start_over: true,
            settle: None,
            locks: None,
        };
        let walk = self.widen_layer(&search, results, scratch, hook, stats);
        (scratch.drain_results(), walk)
    }

    /// Take up the opportunistic phase of a layer-0 walk that `steering`
    /// (deferring it) suspended at its deterministic end, on the beam that
    /// walk ran: the walk's outcome stays the deterministic one.
    pub(in crate::hnsw) fn resume_walk<H: Hook>(
        &self,
        q: &[f32],
        ef: usize,
        steering: Steering<'_>,
        suspended: super::Suspended,
        scratch: &mut Scratch,
        hook: &mut H,
    ) -> (SearchStats, Walk) {
        let mut stats = SearchStats::default();
        let mut search = LayerSearch {
            q,
            ef,
            layer: 0,
            allow: None,
            patience: steering.patience,
            floor_prune: steering.floor_prune,
            start_over: true,
            settle: None,
            locks: None,
        };
        let walk = match steering.filter {
            Filter::Aware { allow, budget, .. } if suspended.aware => {
                let request = AwareSearch {
                    q,
                    ef,
                    allow,
                    visit_budget: budget,
                    patience: steering.patience,
                    floor_prune: steering.floor_prune,
                };
                self.resume_layer_aware(&request, suspended, scratch, hook, &mut stats)
            }
            // A filter-aware walk the far probe routed plain ran the plain
            // beam over the mask.
            Filter::Plain(allow) | Filter::Aware { allow, .. } => {
                search.allow = Some(allow);
                self.resume_layer(&search, suspended, scratch, hook, &mut stats)
            }
            Filter::None => self.resume_layer(&search, suspended, scratch, hook, &mut stats),
        };
        (stats, walk)
    }

    /// Go on with a walk that paused unsettled, under the `steering` it ran
    /// with but for what `settle` says now. The statistics count the rows
    /// scored from here on, and every doubling of the whole walk.
    pub(in crate::hnsw) fn go_on_walk<H: Hook>(
        &self,
        q: &[f32],
        steering: Steering<'_>,
        paused: super::PausedWalk,
        scratch: &mut Scratch,
        hook: &mut H,
    ) -> (SearchStats, Walk) {
        let mut stats = SearchStats::default();
        let search = LayerSearch {
            q,
            ef: 0,
            layer: 0,
            // Only the plain beam pauses, a filter-aware search that was
            // routed to it included.
            allow: match steering.filter {
                Filter::None => None,
                Filter::Plain(allow) | Filter::Aware { allow, .. } => Some(allow),
            },
            patience: steering.patience,
            floor_prune: steering.floor_prune,
            start_over: true,
            settle: steering.settle,
            locks: None,
        };
        let walk = self.go_on(&search, paused, scratch, hook, &mut stats);
        (stats, walk)
    }

    /// Score the entry and descend greedily to its best neighbor at layer 1.
    fn descend(&self, q: &[f32], scratch: &mut Scratch, stats: &mut SearchStats) -> Scored {
        let mut ep = Scored {
            score: self.kernel.dot(q, self.row(self.entry)),
            node: self.entry,
        };
        stats.scored += 1;
        let mut nbrs = std::mem::take(&mut scratch.nbrs);
        for layer in (1..=self.top as usize).rev() {
            ep = self.greedy(q, ep, layer, None, &mut nbrs, stats);
        }
        scratch.nbrs = nbrs;
        ep
    }

    /// The layer-0 walk under [`Filter::Aware`] from the descent's landing
    /// point `ep`. With a route the far probe first decides between giving
    /// the query up ([`Walk::Far`]), walking plain, and walking
    /// filter-aware; a filter-aware walk that completes with the beam
    /// unfilled although the mask allows more rows reports [`Walk::Short`].
    fn walk_aware<H: Hook>(
        &self,
        search: &LayerSearch<'_>,
        aware: AwareFilter<'_>,
        ep: Scored,
        scratch: &mut Scratch,
        hook: &mut H,
        mut stats: SearchStats,
    ) -> (Vec<Scored>, SearchStats, Walk) {
        if let Some(route) = aware.route {
            let probe = self.probe(ep.node, aware.allow, aware.allowed, scratch, &mut stats);
            if probe.far() {
                return (Vec::new(), stats, Walk::Far);
            }
            if probe.local_share() >= route.plain_share {
                scratch.walked_plain = true;
                let plain = LayerSearch {
                    allow: Some(aware.allow),
                    ..*search
                };
                let walk = self.search_layer(&plain, &[ep], scratch, hook, &mut stats);
                return (scratch.drain_results(), stats, walk);
            }
            if aware.allowed <= route.enumerate_rows {
                return (Vec::new(), stats, Walk::Far);
            }
        }
        let adaptive = aware.route.is_some();
        // A first beam that may go deeper once told pauses only on the plain
        // beam; a walk through the mask searches the whole width at once.
        let ef = match search.settle {
            Some(Settle {
                otherwise: Unsettled::PauseFull(width),
                ..
            }) => width,
            _ => search.ef,
        };
        let request = AwareSearch {
            q: search.q,
            ef,
            allow: aware.allow,
            visit_budget: aware.budget,
            patience: search.patience,
            floor_prune: search.floor_prune,
        };
        let outcome = self.search_layer_aware(&request, &[ep], scratch, hook, &mut stats);
        if outcome == Walk::Completed
            && adaptive
            && scratch.res.len() < ef.max(1).min(aware.allowed)
        {
            return (scratch.drain_results(), stats, Walk::Short);
        }
        (scratch.drain_results(), stats, outcome)
    }
}
