//! [`HnswIndex`] as a [`VectorProvider`].

use std::ops::Range;
use std::path::Path;

use crate::vector::{
    first_invalid_coordinate, FilterRegimeCounts, Mask, QualityContract, ScoreDirection,
    VectorBackendConfig, VectorBackendDescriptor, VectorCapability, VectorError, VectorProvider,
    VectorSearchOptions, VectorSearchResults, VectorStreamBatch, VectorStreamControl,
    VectorStreamSummary,
};

use super::answer::Floors;
use super::graph::{self, with_scratch};
use super::plan::Plan;
use super::{Backing, HnswIndex, CONFIG_FORMAT, HNSW};

const BACKEND_VERSION: &str = "1.0.0";

impl VectorProvider for HnswIndex {
    fn descriptor(&self) -> VectorBackendDescriptor {
        let dimension = (self.dim as u64).to_le_bytes();
        let payload = self.config.encode();
        VectorBackendDescriptor {
            backend_kind: HNSW.to_string(),
            backend_version: BACKEND_VERSION.to_string(),
            dimension: Some(self.dim),
            bits_per_dimension: Some(32),
            metric: "inner_product".to_string(),
            score_direction: ScoreDirection::HigherIsBetter,
            scoring_fingerprint: turbo_sha256::sha256(
                [
                    HNSW.as_bytes(),
                    BACKEND_VERSION.as_bytes(),
                    dimension.as_slice(),
                    CONFIG_FORMAT.as_bytes(),
                    payload.as_slice(),
                ]
                .concat()
                .as_slice(),
            )
            .to_hex(),
            quality_contract: QualityContract::ConfiguredAnn,
            capabilities: vec![
                VectorCapability::BatchQuery,
                VectorCapability::CandidateStream,
                VectorCapability::LiveBoundInput,
                VectorCapability::DenseMask,
                VectorCapability::Append,
                VectorCapability::Flush,
                VectorCapability::SnapshotInstall,
                VectorCapability::RawVectorRebuild,
                VectorCapability::MaskEnumeration,
                VectorCapability::PatienceEarlyStop,
                VectorCapability::FloorPruning,
            ],
        }
    }

    fn backend_config(&self) -> Result<VectorBackendConfig, VectorError> {
        self.config.backend_config()
    }

    /// The rows with their links, twice: the seal links them and writes a
    /// copy in its own order.
    fn unsealed_bytes(&self) -> u64 {
        let Backing::Heap(store) = &self.backing else {
            return 0;
        };
        // A row's floats and reciprocal norm; its layer-0 links; its level,
        // its two upper-layer addresses and its share of those layers.
        let row = store.dim * 4 + 4;
        let links = store.m0 * 4 + 16;
        (store.n() * 2 * (row + links)) as u64
    }

    fn len(&self) -> usize {
        match &self.backing {
            Backing::Heap(store) => store.n(),
            Backing::Mapped(mapped) => mapped.n(),
        }
    }

    fn dimension(&self) -> Option<usize> {
        Some(self.dim)
    }

    fn is_mapped(&self) -> bool {
        matches!(self.backing, Backing::Mapped(_))
    }

    fn is_graph_linked(&self) -> bool {
        match &self.backing {
            Backing::Heap(store) => store.is_linked(),
            Backing::Mapped(mapped) => mapped.header().entry != graph::NO_NODE,
        }
    }

    fn as_hnsw(&self) -> Option<&HnswIndex> {
        Some(self)
    }

    /// Append rows and their reciprocal norms to the unlinked heap store
    /// without building graph edges. Queries over an unlinked store answer
    /// by exact SIMD enumeration until [`Self::prepare`] or [`Self::write`]
    /// builds the graph in bulk at seal time.
    fn add(&mut self, vectors: &[f32], dimension: usize) -> Result<(), VectorError> {
        if dimension != self.dim {
            return Err(VectorError::new(format!(
                "vectors have dimension {dimension}, the {HNSW} index expects {}",
                self.dim
            )));
        }
        if !vectors.len().is_multiple_of(self.dim) {
            return Err(VectorError::new(format!(
                "{} values do not form rows of dimension {}",
                vectors.len(),
                self.dim
            )));
        }
        if let Some((row, coord, value)) = first_invalid_coordinate(vectors, self.dim) {
            return Err(VectorError::new(format!(
                "vector {row} coordinate {coord} is invalid: {value}"
            )));
        }
        let store = match &mut self.backing {
            Backing::Heap(store) => store,
            Backing::Mapped(_) => {
                return Err(VectorError::new(format!(
                    "{HNSW} image is served from a map and is sealed; rows cannot be added"
                )))
            }
        };
        store.append_unlinked(vectors)
    }

    /// Build the graph in bulk when the heap store is unlinked and holds at
    /// least [`MIN_GRAPH_ROWS`](super::MIN_GRAPH_ROWS) rows; smaller stores
    /// remain unlinked (`entry = NO_NODE`) and answer by exact SIMD
    /// enumeration.
    fn prepare(&mut self) -> Result<(), VectorError> {
        self.seal_in_place()
    }

    fn write(&self, path: &Path) -> Result<(), VectorError> {
        self.write_image(path)
    }

    /// Top `k` per query at the beam of [`HnswIndex::query_beam`] for the
    /// larger of `k` and `candidate_depth`.
    /// Disallowed rows route but are never returned; `minimum_score` and
    /// `prune_floor` filter the results, and only `prune_floor` may prune; short results are padded with `-1` and
    /// negative infinity.
    fn search(
        &self,
        queries: &[f32],
        k: usize,
        options: VectorSearchOptions<'_>,
    ) -> Result<VectorSearchResults, VectorError> {
        let query_count = self.check_queries(queries)?;
        let ef = self.search_beam(k, &options);
        let node_bits = self.node_allow_bits(options.allow)?;
        let effective_options = match &node_bits {
            Some(bits) => VectorSearchOptions {
                allow: Some(Mask::Bits(bits)),
                ..options
            },
            None => options,
        };
        let plan = Plan {
            settle: Self::settle_unless_named(k, &options),
            ..self.plan(ef, &effective_options)?
        };
        let floors = Floors::of(&effective_options);
        let mut scores = Vec::with_capacity(query_count * k);
        let mut slots = Vec::with_capacity(query_count * k);
        let mut regimes = FilterRegimeCounts::default();
        let mut tail_enumerated_rows = 0u64;
        let mut patience_stopped = 0u32;
        let mut floor_pruned = 0u32;
        let mut graph_rows_scored = 0u64;
        let mut enumerated_part = false;
        let mut doublings = 0;
        let mut restarts = 0u32;
        let mut opportunistic = Vec::with_capacity(query_count);
        with_scratch(|scratch| {
            for query in queries.chunks_exact(self.dim) {
                let answered = self.answer(query, k, ef, floors, &plan, scratch);
                let (hits, answer) = (answered.hits, answered.answer);
                opportunistic.push(
                    answered
                        .opportunistic
                        .into_iter()
                        .map(|(node, score)| (i64::from(node), score))
                        .collect(),
                );
                enumerated_part |= answer.enumerated_part;
                doublings = doublings.max(answer.stats.doublings);
                restarts = restarts.saturating_add(answer.stats.restarts);
                tail_enumerated_rows =
                    tail_enumerated_rows.saturating_add(answer.tail_enumerated_rows);
                patience_stopped += u32::from(answer.patience_stopped);
                floor_pruned += u32::from(answer.floor_pruned);
                graph_rows_scored = graph_rows_scored.saturating_add(answer.stats.scored);
                if answer.budget_handoff {
                    regimes.count_budget_handoff();
                } else if let Some(regime) = answer.regime {
                    regimes.count(regime);
                }
                let nothing = std::iter::repeat((-1, f32::NEG_INFINITY));
                let rows = hits.iter().map(|&(node, score)| (i64::from(node), score));
                for (slot, score) in rows.chain(nothing).take(k.max(hits.len())) {
                    scores.push(score);
                    slots.push(slot);
                }
            }
        });
        let mut parts =
            self.part_summary(query_count, true, (&plan, ef, doublings), enumerated_part);
        parts.entry_restarts = restarts;
        Ok(VectorSearchResults {
            scores,
            slots,
            query_count,
            result_count: k,
            parts,
            regimes,
            tail_enumerated_rows,
            patience_stopped,
            floor_pruned,
            graph_rows_scored,
            opportunistic,
        })
    }

    /// One walk per query at the request's candidate depth, emitting every
    /// allowed row the walk scores exactly at or above the floor, in
    /// batches, as it proceeds. `control` is polled after every expansion;
    /// `Stop` from either callback ends the stream uncompleted, and a floor
    /// raised by either gates the rest of the query and every later one.
    /// A filtered query follows the regimes of `plan`: enumerate emits
    /// every allowed row, and a filter-aware walk that gives the query up
    /// is finished by enumerating the allowed rows it did not reach.
    /// `completed` means every query finished, never that every row was
    /// evaluated. Without a depth the provider refuses: the beam is not
    /// configuration, and a graph walk cannot guess how far to go.
    fn search_streaming_controlled(
        &self,
        queries: &[f32],
        options: VectorSearchOptions<'_>,
        sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Result<VectorStreamSummary, VectorError> {
        self.stream_search(queries, options, sink, control)
    }

    /// A row's transcript is the bytes its score is computed from: the
    /// dimension, then the stored FP32 row little-endian. Nothing else in
    /// the image (norms, links) reaches a reported score.
    fn row_transcripts(
        &self,
        rows: Range<usize>,
        sink: &mut dyn FnMut(usize, &[u8]),
    ) -> Result<(), VectorError> {
        if rows.start > rows.end || rows.end > self.len() {
            return Err(VectorError::new(format!(
                "rows {rows:?} are outside the {} stored vectors",
                self.len()
            )));
        }
        let mut out = Vec::with_capacity(12 + 4 * self.dim);
        for row in rows {
            out.clear();
            out.extend_from_slice(b"HNSW");
            out.extend_from_slice(&(self.dim as u64).to_le_bytes());
            self.row_bytes_into(row, &mut out);
            sink(row, &out);
        }
        Ok(())
    }
}

impl HnswIndex {
    /// The rows a one-reply walk is judged settled by; none when the request
    /// names its beam, which is then the one it gets.
    fn settle_unless_named(k: usize, options: &VectorSearchOptions<'_>) -> Option<graph::Settle> {
        let depth = k.max(options.candidate_depth.unwrap_or(0));
        let rows = Self::settle_rows(depth);
        options.beam.is_none().then(|| graph::Settle::widen(rows))
    }

    /// The beam of a one-reply search: the request's named beam, else the
    /// larger of `k` and its candidate depth, plus the graph's spare.
    fn search_beam(&self, k: usize, options: &VectorSearchOptions<'_>) -> usize {
        self.query_beam(
            options
                .beam
                .unwrap_or_else(|| k.max(options.candidate_depth.unwrap_or(0))),
        )
    }
}
