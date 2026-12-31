//! Search and streaming execution with pre-materialization mask short-circuits
//! for [`super::EmbeddedTurboVec`].

use std::borrow::Cow;

use turbovec::{SearchOptions, StreamControl};

use super::EmbeddedTurboVec;
use crate::vector::{
    first_invalid_coordinate, FilterRegimeCounts, Mask, PartCounts, VectorError,
    VectorSearchOptions, VectorSearchResults, VectorStreamBatch, VectorStreamControl,
    VectorStreamEndReason, VectorStreamSummary,
};

/// Default streaming emission window matching `turbovec`'s `STREAM_CHUNK_ROWS`.
pub(super) const DEFAULT_STREAM_CHUNK_ROWS: usize = 8192;

enum PreparedSearch<'a> {
    /// Lazy index without a committed dimension, empty index, or zero queries.
    Trivial { nq: usize },
    /// Non-empty index with `nq > 0`, where the mask admits zero rows.
    AllMaskedOut { nq: usize },
    /// Non-empty index with `nq > 0` and either no mask or at least one
    /// admitted row. `Mask::All(len >= index_len)` becomes `None` so full-span
    /// segments enter the unmasked kernel without allocating `vec![true; len]`.
    Active { allow: Option<Cow<'a, [bool]>> },
}

impl EmbeddedTurboVec {
    fn native_options<'a>(
        options: VectorSearchOptions<'_>,
        allow: Option<&'a [bool]>,
    ) -> SearchOptions<'a> {
        // Advertises `ExhaustiveQuantized`: unless a plan asks for staged
        // selection, every top-k matches the whole-index scan bit for bit.
        let mut native = SearchOptions::new().with_exhaustive(!options.staged);
        if let Some(allow) = allow {
            native = native.with_mask(allow);
        }
        if let Some(score) = options.result_floor() {
            native = native.with_initial_threshold(score);
        }
        native
    }

    fn map_control(control: VectorStreamControl) -> StreamControl {
        match control {
            VectorStreamControl::Continue => StreamControl::Continue,
            VectorStreamControl::RaiseFloor(floor) => StreamControl::RaiseFloor(floor),
            VectorStreamControl::Stop => StreamControl::Stop,
        }
    }

    fn prepare_search<'a>(
        &self,
        queries: &[f32],
        options: &VectorSearchOptions<'a>,
    ) -> Result<PreparedSearch<'a>, VectorError> {
        let floor = options.result_floor().unwrap_or(f32::NEG_INFINITY);
        assert!(!floor.is_nan(), "initial_threshold must not be NaN");
        let Some(dim) = self.index.dim_opt() else {
            return Ok(PreparedSearch::Trivial { nq: 0 });
        };
        let nq = queries.len() / dim;
        if queries.len() != nq * dim {
            return Err(VectorError::new(format!(
                "query buffer length {} is not a multiple of dimension {dim}",
                queries.len()
            )));
        }
        if let Some((vi, ci, v)) = first_invalid_coordinate(queries, dim) {
            return Err(VectorError::new(format!(
                "invalid query coordinate at query {vi}, coord {ci}: {v}"
            )));
        }
        let len = self.index.len();
        let effective_mask = match options.allow {
            Some(Mask::All(mask_len)) if mask_len >= len => None,
            other => other,
        };
        if let Some(mask) = effective_mask {
            if mask.len() != len {
                return Err(VectorError::new(format!(
                    "mask length {} does not match index length {len}",
                    mask.len()
                )));
            }
        }
        if len == 0 || nq == 0 {
            return Ok(PreparedSearch::Trivial {
                nq: if len == 0 { nq } else { 0 },
            });
        }
        if effective_mask.is_some_and(|m| !m.any_in(0, len)) {
            return Ok(PreparedSearch::AllMaskedOut { nq });
        }
        Ok(PreparedSearch::Active {
            allow: effective_mask.map(|mask| mask.bools()),
        })
    }

    pub(super) fn exec_search(
        &self,
        queries: &[f32],
        k: usize,
        options: VectorSearchOptions<'_>,
    ) -> Result<VectorSearchResults, VectorError> {
        let allow = match self.prepare_search(queries, &options)? {
            PreparedSearch::Trivial { nq } => {
                return Ok(empty_results(nq, PartCounts::default()));
            }
            PreparedSearch::AllMaskedOut { nq } => {
                return Ok(empty_results(
                    nq,
                    PartCounts {
                        total: 1,
                        skipped: 1,
                        ..Default::default()
                    },
                ));
            }
            PreparedSearch::Active { allow } => allow,
        };
        let ran_staged = options.staged && self.staged_eligible();
        let result = self
            .index
            .try_search_with_options(queries, k, Self::native_options(options, allow.as_deref()))
            .map_err(|e| VectorError::new(e.to_string()))?;
        let parts = if ran_staged {
            PartCounts {
                total: 1,
                staged: 1,
                ..Default::default()
            }
        } else {
            PartCounts {
                total: 1,
                scanned: 1,
                ..Default::default()
            }
        };
        Ok(VectorSearchResults {
            scores: result.scores,
            slots: result.indices,
            query_count: result.nq,
            result_count: result.k,
            parts,
            regimes: FilterRegimeCounts::default(),
            tail_enumerated_rows: 0,
            patience_stopped: 0,
            floor_pruned: 0,
            graph_rows_scored: 0,
            opportunistic: vec![Vec::new(); result.nq],
        })
    }

    pub(super) fn exec_stream_chunked(
        &self,
        queries: &[f32],
        options: VectorSearchOptions<'_>,
        chunk_rows: usize,
        sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Result<VectorStreamSummary, VectorError> {
        assert!(
            chunk_rows > 0 && chunk_rows.is_multiple_of(64),
            "chunk_rows must be a positive multiple of 64, got {chunk_rows}"
        );
        let allow = match self.prepare_search(queries, &options)? {
            PreparedSearch::Trivial { nq } => {
                return Ok(empty_stream_summary(nq, PartCounts::default()));
            }
            PreparedSearch::AllMaskedOut { nq } => {
                return Ok(empty_stream_summary(
                    nq,
                    PartCounts {
                        total: 1,
                        skipped: 1,
                        ..Default::default()
                    },
                ));
            }
            PreparedSearch::Active { allow } => allow,
        };
        let mask = options.allow;
        let summary = self
            .index
            .try_search_streaming_chunked_controlled(
                queries,
                Self::native_options(options, allow.as_deref()),
                chunk_rows,
                |batch| {
                    Self::map_control(sink(&VectorStreamBatch {
                        query_index: batch.query_index,
                        block_base: batch.block_base,
                        scores: batch.scores,
                        slots: batch.slots,
                        opportunistic: false,
                    }))
                },
                || Self::map_control(control()),
            )
            .map_err(|e| VectorError::new(e.to_string()))?;
        let read = |_| crate::chunked::chunk_rows_streamed(mask, 0, self.index.len());
        let rows_scanned = summary.completed.then_some(()).and_then(read).unwrap_or(0);
        Ok(VectorStreamSummary {
            query_count: summary.nq,
            emitted: summary.emitted,
            units_scanned: summary.blocks_scanned,
            rows_scanned,
            completed: summary.completed,
            end_reason: if summary.completed {
                VectorStreamEndReason::Exhausted
            } else {
                VectorStreamEndReason::Abandoned
            },
            parts: PartCounts {
                total: 1,
                scanned: u32::from(summary.completed),
                ..Default::default()
            },
            regimes: FilterRegimeCounts::default(),
            tail_enumerated_rows: 0,
            patience_stopped: 0,
            floor_pruned: 0,
            local_kth: None,
        })
    }
}

fn empty_results(query_count: usize, parts: PartCounts) -> VectorSearchResults {
    VectorSearchResults {
        scores: Vec::new(),
        slots: Vec::new(),
        query_count,
        result_count: 0,
        parts,
        regimes: FilterRegimeCounts::default(),
        tail_enumerated_rows: 0,
        patience_stopped: 0,
        floor_pruned: 0,
        graph_rows_scored: 0,
        opportunistic: vec![Vec::new(); query_count],
    }
}

fn empty_stream_summary(query_count: usize, parts: PartCounts) -> VectorStreamSummary {
    VectorStreamSummary {
        query_count,
        emitted: 0,
        units_scanned: 0,
        rows_scanned: 0,
        completed: true,
        end_reason: VectorStreamEndReason::Exhausted,
        parts,
        regimes: FilterRegimeCounts::default(),
        tail_enumerated_rows: 0,
        patience_stopped: 0,
        floor_pruned: 0,
        local_kth: None,
    }
}
