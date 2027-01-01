//! A streamed query whose walk pauses when it ends unsettled, and goes on
//! once it is known what a row has to score to matter. Whether a wider beam
//! helps the answer is not for one shard to know: its late rows may all be
//! under what other shards have.

use std::cell::Cell;

use crate::vector::{
    FilterRegime, FloorPruneSpec, Mask, VectorError, VectorSearchOptions, VectorStreamBatch,
    VectorStreamControl, VectorStreamEndReason, VectorStreamSummary,
};

use super::super::graph::{self, with_scratch, Settle, Unsettled};
use super::super::plan::Plan;
use super::super::stream_hook::StreamHook;
use super::super::HnswIndex;
use super::DeferredWalks;

/// What a stream that may pause collects beside its rows.
#[derive(Default)]
pub(super) struct Pausing {
    /// How many of its best scores it reports.
    report: usize,
    /// The beam a first beam that settled goes on to once it is told the
    /// floor (`VectorSearchOptions::deepen_to`).
    full: Option<usize>,
    best: Vec<f32>,
    walk: Option<graph::PausedWalk>,
}

/// A query's walk over one graph, paused where its first beam ended.
pub(crate) struct PausedQuery(graph::PausedWalk);

impl PausedQuery {
    /// The memory it holds.
    pub(crate) fn bytes(&self) -> usize {
        self.0.bytes()
    }
}

/// What going on with a paused walk came to.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Resumed {
    pub(crate) emitted: usize,
    pub(crate) scored: usize,
    /// How often the whole walk doubled its beam, and the beam after that.
    pub(crate) doublings: u32,
    pub(crate) beam: usize,
    /// How often going on set out again from the graph's entry.
    pub(crate) restarts: u32,
    /// The control stopped it before it ended.
    pub(crate) stopped: bool,
}

impl Resumed {
    /// Count in another part's walk.
    pub(crate) fn add(&mut self, part: Self) {
        self.emitted += part.emitted;
        self.scored += part.scored;
        self.doublings = self.doublings.max(part.doublings);
        self.beam = self.beam.max(part.beam);
        self.restarts = self.restarts.saturating_add(part.restarts);
        self.stopped |= part.stopped;
    }

    /// Count it into the summary of the stream it went on from.
    pub(crate) fn count_into(&self, summary: &mut VectorStreamSummary) {
        summary.emitted += self.emitted;
        summary.units_scanned += self.scored;
        let beam = u32::try_from(self.beam).unwrap_or(u32::MAX);
        summary.parts.widest_beam = summary.parts.widest_beam.max(beam);
        summary.parts.beam_doublings = summary.parts.beam_doublings.max(self.doublings);
        summary.parts.entry_restarts = summary.parts.entry_restarts.saturating_add(self.restarts);
        if self.stopped {
            summary.completed = false;
            summary.end_reason = VectorStreamEndReason::Abandoned;
        }
    }
}

impl DeferredWalks {
    /// How a walk for `depth` rows settles.
    pub(super) fn settle(&self, depth: usize) -> Settle {
        Settle {
            rows: HnswIndex::settle_rows(depth),
            otherwise: match &self.pausing {
                Some(Pausing {
                    full: Some(width), ..
                }) => Unsettled::PauseFull(*width),
                Some(_) => Unsettled::Pause,
                None => Unsettled::Widen,
            },
        }
    }

    /// The beam a first beam goes on to once told, when it may.
    pub(super) fn full(&self) -> Option<usize> {
        self.pausing.as_ref().and_then(|pausing| pausing.full)
    }

    /// How many of its best scores the stream has to keep count of.
    pub(super) fn reported(&self) -> Option<usize> {
        let report = self.pausing.as_ref()?.report;
        (report > 0).then_some(report)
    }

    /// Take what the query that just ended set aside in `scratch`.
    pub(super) fn take(&mut self, scratch: &mut graph::Scratch, hook: &mut StreamHook<'_>) {
        self.walks.push(scratch.suspended.take());
        if let Some(pausing) = &mut self.pausing {
            pausing.walk = scratch.paused.take();
            pausing.best = hook.local_best(pausing.report);
        }
    }
}

impl HnswIndex {
    /// Stream one query. A walk that ends unsettled pauses there: it comes
    /// back for [`Self::stream_go_on`], with the best `report` scores of all
    /// this graph's walk found, whatever a live floor kept from the sink.
    pub(crate) fn stream_pausing(
        &self,
        query: &[f32],
        options: VectorSearchOptions<'_>,
        report: usize,
        sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Result<(VectorStreamSummary, Vec<f32>, Option<PausedQuery>), VectorError> {
        if self.check_queries(query)? != 1 {
            return Err(VectorError::new("a stream that may pause takes one query"));
        }
        if options.opportunistic_hops.is_some() || options.share_first.is_some() {
            return Err(VectorError::new(
                "an opportunistic or share-first walk does not pause",
            ));
        }
        let full = match options.deepen_to {
            Some(deep) => match self.deepened(&options, deep)? {
                Some(width) => Some(width),
                None => return self.at_full_depth(query, options, deep, sink, control),
            },
            None => None,
        };
        let mut aside = DeferredWalks {
            pausing: Some(Pausing {
                report,
                full,
                ..Default::default()
            }),
            ..Default::default()
        };
        let summary = self.stream_walks(query, options, &mut aside, sink, control)?;
        let pausing = aside.pausing.unwrap_or_default();
        let paused = pausing.walk.filter(|_| summary.completed).map(PausedQuery);
        Ok((summary, pausing.best, paused))
    }

    /// The beam a first beam under `options` goes on to for `deep` rows, when
    /// that is at least twice as wide: a wider beam by less than one doubling
    /// saves too little to wait for the other shards. `None` otherwise, and
    /// when the search at that width could not be a plain walk.
    fn deepened(
        &self,
        options: &VectorSearchOptions<'_>,
        deep: usize,
    ) -> Result<Option<usize>, VectorError> {
        let first = self.stream_ef(options)?;
        let width = self.query_beam(deep);
        let wide = width >= first.saturating_mul(2);
        Ok((wide && self.walks_plain(width, options)?).then_some(width))
    }

    /// Whether a search under `options` at a beam of `width` is the plain
    /// walk, the one search that pauses and goes on. A walk with patience
    /// ends where patience says, and a mask may be answered by enumerating
    /// it or by a walk through it; none of those widens, so a first beam
    /// that took one would end at the first depth.
    fn walks_plain(
        &self,
        width: usize,
        options: &VectorSearchOptions<'_>,
    ) -> Result<bool, VectorError> {
        let bits = self.node_allow_bits(options.allow)?;
        let options = VectorSearchOptions {
            allow: bits.as_ref().map(Mask::Bits).or(options.allow),
            ..*options
        };
        let plan = self.plan(width, &options)?;
        let plain = match plan.regime {
            None | Some(FilterRegime::Plain) => true,
            // The far probe may route it plain, and the walk pauses then;
            // routed otherwise it searches the whole width at once.
            Some(FilterRegime::FilterAware) => plan.route.is_some(),
            Some(FilterRegime::Enumerate) => false,
        };
        Ok(plain && plan.patience.patience == 0)
    }

    /// The plan a streamed walk of `options` runs on at a beam of `ef`. A
    /// first beam that may go deeper routes a mask as the search of the
    /// whole depth would: the far probe's thresholds and the walk's budget
    /// are those of the whole width.
    pub(super) fn stream_plan<'a>(
        &self,
        ef: usize,
        options: &VectorSearchOptions<'a>,
        aside: &DeferredWalks,
    ) -> Result<Plan<'a>, VectorError> {
        let plan = self.plan(ef, options)?;
        let Some(width) = aside.full().filter(|_| plan.route.is_some()) else {
            return Ok(plan);
        };
        let whole = self.plan(width, options)?;
        Ok(Plan {
            route: whole.route,
            budget: whole.budget,
            ..plan
        })
    }

    /// The walk a first beam not worth pausing gives way to: the whole
    /// depth at once, with nothing pruned, as a walk without a floor goes.
    fn at_full_depth(
        &self,
        query: &[f32],
        options: VectorSearchOptions<'_>,
        deep: usize,
        sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Result<(VectorStreamSummary, Vec<f32>, Option<PausedQuery>), VectorError> {
        let options = VectorSearchOptions {
            candidate_depth: Some(deep),
            deepen_to: None,
            floor_prune: options.floor_prune.map(|spec| FloorPruneSpec {
                enabled: false,
                ..spec
            }),
            ..options
        };
        let mut aside = DeferredWalks::default();
        let summary = self.stream_walks(query, options, &mut aside, sink, control)?;
        Ok((summary, Vec::new(), None))
    }

    /// [`Self::stream_pausing`] for a graph no paused walk can outlast the
    /// call on: an unsettled walk goes on at once. The scores are those of
    /// the walk up to where it would have paused.
    pub(crate) fn stream_reporting(
        &self,
        query: &[f32],
        options: VectorSearchOptions<'_>,
        report: usize,
        sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Result<(VectorStreamSummary, Vec<f32>), VectorError> {
        let floor = Cell::new(options.minimum_score);
        let note = |verdict: VectorStreamControl| {
            if let VectorStreamControl::RaiseFloor(raised) = verdict {
                floor.set(Some(floor.get().map_or(raised, |held| held.max(raised))));
            }
            verdict
        };
        let mut sink = |batch: &VectorStreamBatch<'_>| note(sink(batch));
        let mut control = || note(control());
        let (mut summary, best, paused) =
            self.stream_pausing(query, options, report, &mut sink, &mut control)?;
        if let Some(paused) = paused {
            let options = VectorSearchOptions {
                minimum_score: floor.get(),
                ..options
            };
            let all = f32::NEG_INFINITY;
            self.stream_go_on(query, options, paused, all, &mut sink, &mut control)?
                .count_into(&mut summary);
        }
        Ok((summary, best))
    }
    /// How a walk that paused goes on: when to call it settled, the floor
    /// it prunes under, and its routing margin. `sends_from` is the bar the
    /// shards were told, `bar` that bar lowered by the kernel's slack.
    /// Under a first depth the bar is the floor every shard's rows prove:
    /// the walk goes on to its whole depth, pruning under it with a routing
    /// margin.
    pub(in crate::hnsw) fn going_on(
        &self,
        options: &VectorSearchOptions<'_>,
        paused: &PausedQuery,
        (sends_from, bar): (f32, f32),
        depth: usize,
    ) -> (Settle, f32, Option<super::CapClamp>) {
        let Some(deep) = options.deepen_to else {
            let settle = Settle {
                rows: Self::settle_rows(depth),
                otherwise: Unsettled::WidenFrom(bar),
            };
            return (
                settle,
                options.prune_floor.unwrap_or(f32::NEG_INFINITY),
                None,
            );
        };
        let width = self.query_beam(deep);
        let mut clamp = super::cap_margin::clamp_under(sends_from, width, options);
        clamp.offer_all(paused.0.scores());
        let settle = Settle {
            rows: Self::settle_rows(deep),
            otherwise: Unsettled::Deepen(width),
        };
        (settle, sends_from, Some(clamp))
    }

    /// Go on with a walk [`Self::stream_pausing`] paused, under the same
    /// `options` but for the live floor: while it is unsettled and found a
    /// row late that scores at least `bar`, it widens as it would have at
    /// once. Rows it had scored are not sent again.
    pub(crate) fn stream_go_on(
        &self,
        query: &[f32],
        options: VectorSearchOptions<'_>,
        paused: PausedQuery,
        bar: f32,
        sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Result<Resumed, VectorError> {
        let options = VectorSearchOptions {
            candidate_depth: options.deepen_to.or(options.candidate_depth),
            ..options
        };
        let ef = self.stream_ef(&options)?;
        let node_bits = self.node_allow_bits(options.allow)?;
        let options = match &node_bits {
            Some(bits) => VectorSearchOptions {
                allow: Some(Mask::Bits(bits)),
                ..options
            },
            None => options,
        };
        // The bar is an exact score, a walk's scores are not quite.
        let slack = self.kernel_slack(query);
        // At least `k` rows of the shards score at or above the bar, so a
        // row under it cannot be in the answer and is not sent.
        let sends_from = bar;
        let bar = ((f64::from(bar) - slack) as f32).next_down();
        let depth = options.candidate_depth.unwrap_or(ef);
        let (settle, prune, clamp) = self.going_on(&options, &paused, (sends_from, bar), depth);
        let plan = Plan {
            settle: Some(settle),
            ..self.plan(ef, &options)?
        };
        let mut floor = options
            .minimum_score
            .unwrap_or(f32::NEG_INFINITY)
            .max(sends_from);
        Ok(with_scratch(|scratch| {
            let hook = StreamHook::new(
                (0, query),
                self.node_to_row_slice(),
                (prune, &mut floor),
                (None, options.top_rows),
                slack,
                sink,
                control,
            );
            let mut hook = hook.with_cap_clamp(clamp);
            let stats = self.go_on_plan(query, ef, &plan, paused.0, scratch, &mut hook);
            hook.flush();
            Resumed {
                emitted: hook.emitted,
                scored: stats.scored as usize,
                doublings: stats.doublings,
                beam: ef.saturating_mul(1 << stats.doublings),
                restarts: stats.restarts,
                stopped: hook.stopped,
            }
        }))
    }
}
