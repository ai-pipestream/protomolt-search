//! The experimental IVF index as a provider of the engine.

use std::path::Path;
use std::sync::{
    atomic::{AtomicUsize, Ordering as AtomicOrdering},
    Arc,
};

use pipestream_search::vector::{
    PartCounts, QualityContract, ScoreDirection, VectorBackendConfig, VectorBackendDescriptor,
    VectorCapability, VectorError, VectorProvider, VectorSearchOptions, VectorSearchResults,
    VectorStreamBatch, VectorStreamControl, VectorStreamSummary,
};
use serde_json::json;
use turbovec_ivf::ivf::IvfIndex;

use super::IVF_REVISION;

#[derive(Clone)]
pub(crate) struct IvfControl {
    nprobe: Arc<AtomicUsize>,
}

impl IvfControl {
    pub(crate) fn set_nprobe(&self, nprobe: usize) {
        self.nprobe.store(nprobe, AtomicOrdering::Relaxed);
    }
}

pub(crate) struct ExperimentalIvf {
    index: IvfIndex,
    dimension: usize,
    bit_width: usize,
    nlist: usize,
    fit_threshold: usize,
    nprobe: Arc<AtomicUsize>,
}

impl ExperimentalIvf {
    pub(crate) fn new(
        dimension: usize,
        bit_width: usize,
        nlist: usize,
        fit_threshold: usize,
    ) -> Result<(Self, IvfControl), VectorError> {
        let index = IvfIndex::new(dimension, bit_width, nlist)
            .map_err(|error| VectorError::new(error.to_string()))?
            .with_fit_threshold(fit_threshold);
        let nprobe = Arc::new(AtomicUsize::new(nlist));
        Ok((
            Self {
                index,
                dimension,
                bit_width,
                nlist,
                fit_threshold,
                nprobe: Arc::clone(&nprobe),
            },
            IvfControl { nprobe },
        ))
    }

    fn config_payload(&self) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "bit_width": self.bit_width,
            "nlist": self.nlist,
            "fit_threshold": self.fit_threshold,
            "upstream_revision": IVF_REVISION,
        }))
        .expect("static IVF config is serializable")
    }
}

impl VectorProvider for ExperimentalIvf {
    fn descriptor(&self) -> VectorBackendDescriptor {
        VectorBackendDescriptor {
            backend_kind: "experimental-turbovec-ivf".into(),
            backend_version: format!("0.0.0+{IVF_REVISION}"),
            dimension: Some(self.dimension),
            bits_per_dimension: Some(self.bit_width as u32),
            metric: "inner_product".into(),
            score_direction: ScoreDirection::HigherIsBetter,
            scoring_fingerprint: format!(
                "experimental-turbovec-ivf:{IVF_REVISION}:d{}:b{}:nlist{}:fit{}",
                self.dimension, self.bit_width, self.nlist, self.fit_threshold
            ),
            quality_contract: QualityContract::ConfiguredAnn,
            capabilities: vec![VectorCapability::BatchQuery, VectorCapability::Append],
        }
    }

    fn backend_config(&self) -> Result<VectorBackendConfig, VectorError> {
        Ok(VectorBackendConfig {
            backend_kind: "experimental-turbovec-ivf".into(),
            config_format: "application/vnd.ai.pipestream.experimental-turbovec-ivf+json;version=1"
                .into(),
            payload: self.config_payload(),
        })
    }

    fn len(&self) -> usize {
        self.index.len()
    }

    fn dimension(&self) -> Option<usize> {
        Some(self.dimension)
    }

    fn add(&mut self, vectors: &[f32], dimension: usize) -> Result<(), VectorError> {
        if dimension != self.dimension {
            return Err(VectorError::new(format!(
                "experimental IVF dimension is {}, add supplied {dimension}",
                self.dimension
            )));
        }
        if !vectors.len().is_multiple_of(dimension) {
            return Err(VectorError::new(format!(
                "vector buffer length {} is not a multiple of dimension {dimension}",
                vectors.len()
            )));
        }
        self.index.add(vectors);
        Ok(())
    }

    fn prepare(&mut self) -> Result<(), VectorError> {
        self.index.fit();
        Ok(())
    }

    fn write(&self, path: &Path) -> Result<(), VectorError> {
        Err(VectorError::new(format!(
            "experimental IVF revision {IVF_REVISION} has no persistence surface; refusing write {}",
            path.display()
        )))
    }

    fn search(
        &self,
        queries: &[f32],
        k: usize,
        options: VectorSearchOptions<'_>,
    ) -> Result<VectorSearchResults, VectorError> {
        if options.allow.is_some() {
            return Err(VectorError::new(
                "experimental IVF has no dense-mask search; post-filtering an ANN top-k cannot certify the allowed top-k",
            ));
        }
        if !queries.len().is_multiple_of(self.dimension) {
            return Err(VectorError::new(format!(
                "query buffer length {} is not a multiple of dimension {}",
                queries.len(),
                self.dimension
            )));
        }
        let query_count = queries.len() / self.dimension;
        let nprobe = self.nprobe.load(AtomicOrdering::Relaxed).min(self.nlist);
        let mut scores = Vec::with_capacity(query_count * k);
        let mut slots = Vec::with_capacity(query_count * k);

        // Preserve the prototype's optimized batch path whenever it returns
        // the documented nq x k rectangle. Its flattened return has no row
        // offsets when a probe set contains fewer than k unique vectors, so a
        // short batch is rerun row-by-row and padded explicitly.
        let (batch_scores, batch_ids) = self.index.search(queries, k, nprobe);
        let rectangular =
            batch_scores.len() == query_count * k && batch_ids.len() == query_count * k;
        for (query_index, query) in queries.chunks_exact(self.dimension).enumerate() {
            let row_start = scores.len();
            let (owned_scores, owned_ids);
            let (row_scores, row_ids): (&[f32], &[u64]) = if rectangular {
                (
                    &batch_scores[query_index * k..(query_index + 1) * k],
                    &batch_ids[query_index * k..(query_index + 1) * k],
                )
            } else {
                (owned_scores, owned_ids) = self.index.search(query, k, nprobe);
                (&owned_scores, &owned_ids)
            };
            for (&score, &id) in row_scores.iter().zip(row_ids).take(k) {
                if options.minimum_score.is_some_and(|minimum| score < minimum) {
                    continue;
                }
                let id = i64::try_from(id)
                    .map_err(|_| VectorError::new(format!("IVF id {id} exceeds i64")))?;
                scores.push(score);
                slots.push(id);
            }
            while scores.len() - row_start < k {
                scores.push(f32::NEG_INFINITY);
                slots.push(-1);
            }
        }
        Ok(VectorSearchResults {
            scores,
            slots,
            query_count,
            result_count: k,
            // Configured ANN without exhaustive completion claims no technique, even
            // at nprobe = nlist, so a searched index counts in `total` alone.
            parts: PartCounts {
                total: u32::from(query_count > 0 && !self.index.is_empty()),
                ..Default::default()
            },
            regimes: Default::default(),
            tail_enumerated_rows: 0,
            patience_stopped: 0,
            floor_pruned: 0,
            graph_rows_scored: 0,
            opportunistic: vec![Vec::new(); query_count],
        })
    }

    fn search_streaming_controlled(
        &self,
        _queries: &[f32],
        _options: VectorSearchOptions<'_>,
        _sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        _control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Result<VectorStreamSummary, VectorError> {
        Err(VectorError::new(
            "experimental IVF has no candidate stream or exhaustive completion certificate",
        ))
    }
}
