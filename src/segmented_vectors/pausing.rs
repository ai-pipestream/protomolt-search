//! A segmented stream whose unsettled walks pause: every part streams what
//! its first beam finds, and the parts still finding good rows late go on
//! once it is known what a row has to score to matter to the whole answer.

use std::cell::Cell;
use std::sync::Arc;

use crate::hnsw::{HnswIndex, PausedQuery, Resumed};
use crate::vector::{
    OwnedMask, VectorError, VectorIndex, VectorSearchOptions, VectorStreamBatch,
    VectorStreamControl, VectorStreamSummary,
};

use super::opportunistic::forward;
use super::search::{segment_options, stream_segmented_parts, StreamState};
use super::SegmentedProvider;

type Sink<'a> = &'a mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl;
type Control<'a> = &'a mut dyn FnMut() -> VectorStreamControl;

/// What the parts of a stream that may pause leave behind.
#[derive(Default)]
pub(super) struct Pausing {
    report: usize,
    best: Vec<f32>,
    parts: Vec<PausedPart>,
    /// A walk that could not be kept widened at once.
    at_once: bool,
}

/// A part whose walk paused, with what it needs to go on as it began.
struct PausedPart {
    base: usize,
    rows: usize,
    image: Arc<VectorIndex>,
    allow: Option<OwnedMask>,
    prune: Option<f32>,
    walk: PausedQuery,
}

/// A scan whose unsettled walks paused. It shares the parts' images and
/// needs nothing else of the shard, so it holds no lock.
pub(crate) struct PausedScan {
    parts: Vec<PausedPart>,
    /// The rows a scan of the whole shard could return.
    shard_eligible: usize,
}

/// A stream that may have paused: its summary up to there, the best scores
/// asked for, best first, whether a walk had to widen at once, and the scan
/// to go on with, unless it has settled.
pub(crate) struct FirstPass {
    pub(crate) summary: VectorStreamSummary,
    pub(crate) best: Vec<f32>,
    pub(crate) at_once: bool,
    pub(crate) paused: Option<PausedScan>,
}

impl FirstPass {
    /// A stream none of whose walks paused or could have.
    pub(crate) fn settled(summary: VectorStreamSummary) -> Self {
        Self {
            summary,
            best: Vec::new(),
            at_once: false,
            paused: None,
        }
    }
}

impl Pausing {
    /// Stream one graph part, and keep its walk when it pauses.
    pub(super) fn run_part(
        &mut self,
        state: &mut StreamState,
        (base, rows, image): (usize, usize, Arc<VectorIndex>),
        query: &[f32],
        options: VectorSearchOptions<'_>,
        (sink, control): (Sink<'_>, Control<'_>),
    ) -> Result<(), VectorError> {
        let graph = image
            .as_hnsw()
            .ok_or_else(|| VectorError::new("only a graph part pauses"))?;
        let report = self.report;
        let (best, walk) = state.run_part(base, sink, control, |sink, control| {
            let (summary, best, walk) =
                graph.stream_pausing(query, options, report, sink, control)?;
            Ok((summary, (best, walk)))
        })?;
        self.best.extend(best);
        if let Some(walk) = walk {
            self.parts.push(PausedPart {
                base,
                rows,
                allow: options.allow.and_then(|allow| allow.slice(0, rows)),
                prune: options.prune_floor,
                image,
                walk,
            });
        }
        Ok(())
    }

    /// Stream a graph part that a write may change, such as the tail: no
    /// walk outlasts the call on it.
    pub(super) fn run_unshared(
        &mut self,
        state: &mut StreamState,
        (base, graph): (usize, &HnswIndex),
        query: &[f32],
        options: VectorSearchOptions<'_>,
        (sink, control): (Sink<'_>, Control<'_>),
    ) -> Result<(), VectorError> {
        let report = self.report;
        let (best, widened) = state.run_part(base, sink, control, |sink, control| {
            let (summary, best) = graph.stream_reporting(query, options, report, sink, control)?;
            let widened = summary.parts.beam_doublings > 0;
            Ok((summary, (best, widened)))
        })?;
        self.best.extend(best);
        self.at_once |= widened;
        Ok(())
    }
}

impl SegmentedProvider {
    /// Stream one query with every sealed graph's walk pausing when it ends
    /// unsettled. `report` asks for that many of the best scores of the
    /// rows found, whatever a live floor kept from the sink.
    pub(crate) fn stream_pausing(
        &self,
        query: &[f32],
        options: VectorSearchOptions<'_>,
        report: usize,
        sink: Sink<'_>,
        control: Control<'_>,
    ) -> Result<FirstPass, VectorError> {
        let mut pausing = Pausing {
            report,
            ..Default::default()
        };
        let how = (self, None);
        let summary =
            stream_segmented_parts(how, query, options, Some(&mut pausing), sink, control)?;
        let Pausing {
            mut best,
            parts,
            at_once,
            ..
        } = pausing;
        best.sort_unstable_by(|a, b| b.total_cmp(a));
        best.truncate(report);
        let rows = options
            .allow
            .map_or(self.tail_base + self.tail.len(), |m| m.count());
        let paused = (summary.completed && !parts.is_empty()).then_some(PausedScan {
            parts,
            shard_eligible: rows,
        });
        Ok(FirstPass {
            summary,
            best,
            at_once,
            paused,
        })
    }
}

impl PausedScan {
    /// The memory its walks hold, beside the images they share.
    pub(crate) fn bytes(&self) -> usize {
        let allowed = |part: &PausedPart| match &part.allow {
            Some(OwnedMask::Bits(_)) => part.rows / 8,
            Some(OwnedMask::Bools(allow)) => allow.len(),
            _ => 0,
        };
        self.parts
            .iter()
            .map(|part| part.walk.bytes() + allowed(part))
            .sum()
    }

    /// Go on with every part whose walk found a row late that scores at
    /// least `bar`, under the `options` the scan began with; its floor is
    /// the live one. Rows sent before are not sent again.
    pub(crate) fn go_on(
        self,
        query: &[f32],
        options: &VectorSearchOptions<'_>,
        bar: f32,
        sink: Sink<'_>,
        control: Control<'_>,
    ) -> Result<Resumed, VectorError> {
        let floor = Cell::new(options.minimum_score);
        let mut total = Resumed::default();
        for part in self.parts {
            let graph = part
                .image
                .as_hnsw()
                .ok_or_else(|| VectorError::new("only a graph part pauses"))?;
            let part_options = segment_options(
                options,
                part.allow.as_ref().map(OwnedMask::as_mask),
                (floor.get(), part.prune),
                part.rows,
                self.shard_eligible,
            );
            let note = |verdict: VectorStreamControl| {
                if let VectorStreamControl::RaiseFloor(raised) = verdict {
                    floor.set(Some(floor.get().map_or(raised, |held| held.max(raised))));
                }
                verdict
            };
            let mut remapped = Vec::new();
            let mut part_sink = |batch: &VectorStreamBatch<'_>| {
                note(forward(part.base, batch, &mut remapped, sink))
            };
            let mut part_control = || note(control());
            let went = graph.stream_go_on(
                query,
                part_options,
                part.walk,
                bar,
                &mut part_sink,
                &mut part_control,
            )?;
            total.add(went);
            if went.stopped {
                break;
            }
        }
        Ok(total)
    }
}
