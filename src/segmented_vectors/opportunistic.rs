//! A segmented stream's opportunistic phases: every part's deterministic
//! walk streams first and suspends its opportunistic phase; the phases run
//! once every part's deterministic rows are out, so a stop during them
//! costs no deterministic row.

use crate::hnsw::DeferredWalks;
use crate::vector::{
    OwnedMask, VectorError, VectorIndex, VectorSearchOptions, VectorStreamBatch,
    VectorStreamControl, VectorStreamSummary,
};

use super::search::{segment_options, StreamState};

/// Send `batch` of the part at `base` on with its slots in shard space.
pub(super) fn forward(
    base: usize,
    batch: &VectorStreamBatch<'_>,
    remapped: &mut Vec<i64>,
    sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
) -> VectorStreamControl {
    remapped.clear();
    remapped.extend(
        batch
            .slots
            .iter()
            .map(|&s| if s < 0 { s } else { s + base as i64 }),
    );
    sink(&VectorStreamBatch {
        query_index: batch.query_index,
        block_base: base + batch.block_base,
        scores: batch.scores,
        slots: remapped,
        opportunistic: batch.opportunistic,
    })
}

/// Stream one part. A graph part asked for an opportunistic bound streams
/// its deterministic walks and hands back their suspended phases.
pub(super) fn stream_image(
    image: &VectorIndex,
    queries: &[f32],
    (options, chunk_rows): (VectorSearchOptions<'_>, Option<usize>),
    sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
    control: &mut dyn FnMut() -> VectorStreamControl,
) -> Result<(VectorStreamSummary, Option<DeferredWalks>), VectorError> {
    if let (Some(_), Some(graph)) = (options.opportunistic_hops, image.as_hnsw()) {
        let (summary, deferred) = graph.stream_deferred(queries, options, sink, control)?;
        return Ok((summary, (!deferred.is_empty()).then_some(deferred)));
    }
    let summary = match chunk_rows {
        Some(rows) => {
            image.try_search_streaming_chunked_controlled(queries, options, rows, sink, control)?
        }
        None => image.try_search_streaming_controlled(queries, options, sink, control)?,
    };
    Ok((summary, None))
}

/// A part whose deterministic walks suspended an opportunistic phase: what
/// its resume needs to stream under the options the walks ran with.
pub(super) struct PendingPart<'a> {
    pub(super) base: usize,
    pub(super) rows: usize,
    pub(super) image: &'a VectorIndex,
    pub(super) allow: Option<OwnedMask>,
    pub(super) prune: Option<f32>,
    pub(super) deferred: DeferredWalks,
}

impl StreamState {
    /// Stream the suspended phases of `pending`, in part order. Every row is
    /// opportunistic; a raised floor applies, and a stop ends these phases
    /// without abandoning the scan, whose deterministic rows are all out.
    pub(super) fn resume_parts(
        &mut self,
        pending: Vec<PendingPart<'_>>,
        queries: &[f32],
        (options, shard_eligible): (&VectorSearchOptions<'_>, usize),
        sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Result<(), VectorError> {
        let stop = std::cell::Cell::new(false);
        for part in pending {
            let Some(graph) = part.image.as_hnsw() else {
                continue;
            };
            if stop.get() {
                break;
            }
            let part_options = segment_options(
                options,
                part.allow.as_ref().map(OwnedMask::as_mask),
                (self.floors().0, part.prune),
                part.rows,
                shard_eligible,
            );
            let (emitted, scored) = {
                let state = &*self;
                let mut remapped = Vec::new();
                let note = |verdict: VectorStreamControl| {
                    match verdict {
                        VectorStreamControl::Stop => stop.set(true),
                        raised => state.note(raised),
                    }
                    verdict
                };
                let mut part_sink = |batch: &VectorStreamBatch<'_>| {
                    note(forward(part.base, batch, &mut remapped, sink))
                };
                let mut part_control = || note(control());
                graph.stream_resume(
                    queries,
                    part_options,
                    part.deferred,
                    &mut part_sink,
                    &mut part_control,
                )?
            };
            self.add_resumed(emitted, scored);
        }
        Ok(())
    }
}
