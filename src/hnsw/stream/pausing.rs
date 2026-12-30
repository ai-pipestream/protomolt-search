//! A streamed query whose walk pauses when it ends unsettled, and goes on
//! once it is known what a row has to score to matter. Whether a wider beam
//! helps the answer is not for one shard to know: its late rows may all be
//! under what other shards have.

use std::cell::Cell;

use crate::vector::{
    Mask, VectorError, VectorSearchOptions, VectorStreamBatch, VectorStreamControl,
    VectorStreamEndReason, VectorStreamSummary,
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
            otherwise: match self.pausing {
                Some(_) => Unsettled::Pause,
                None => Unsettled::Widen,
            },
        }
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
        let mut aside = DeferredWalks {
            pausing: Some(Pausing {
                report,
                ..Default::default()
            }),
            ..Default::default()
        };
        let summary = self.stream_walks(query, options, &mut aside, sink, control)?;
        let pausing = aside.pausing.unwrap_or_default();
        let paused = pausing.walk.filter(|_| summary.completed).map(PausedQuery);
        Ok((summary, pausing.best, paused))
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
        let plan = Plan {
            settle: Some(Settle {
                rows: Self::settle_rows(depth),
                otherwise: Unsettled::WidenFrom(bar),
            }),
            ..self.plan(ef, &options)?
        };
        let prune = options.prune_floor.unwrap_or(f32::NEG_INFINITY);
        let mut floor = options
            .minimum_score
            .unwrap_or(f32::NEG_INFINITY)
            .max(sends_from);
        Ok(with_scratch(|scratch| {
            let mut hook = StreamHook::new(
                (0, query),
                self.node_to_row_slice(),
                (prune, &mut floor),
                (None, options.top_rows),
                slack,
                sink,
                control,
            );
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
