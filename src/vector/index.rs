//! The sized product-side handle around a vector provider.

use std::fmt;
use std::ops::Range;
use std::path::Path;

use super::{
    checked_row_transcripts, embedded_turbovec, Mask, ScanMemory, VectorBackendConfig,
    VectorBackendDescriptor, VectorError, VectorProvider, VectorSearchOptions, VectorSearchResults,
    VectorStreamBatch, VectorStreamControl, VectorStreamSummary, EMBEDDED_TURBOVEC,
};

/// Sized product-side handle around an arbitrary vector engine.
pub struct VectorIndex {
    pub(super) engine: Box<dyn VectorProvider>,
}

impl fmt::Debug for VectorIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VectorIndex")
            .field("descriptor", &self.descriptor())
            .field("len", &self.len())
            .finish()
    }
}

impl VectorIndex {
    /// The segmented provider behind this index, when it is one.
    pub fn as_segmented(&self) -> Option<&crate::segmented_vectors::SegmentedProvider> {
        self.engine.as_segmented()
    }

    pub(crate) fn as_hnsw(&self) -> Option<&crate::hnsw::HnswIndex> {
        self.engine.as_hnsw()
    }

    pub fn as_segmented_mut(&mut self) -> Option<&mut crate::segmented_vectors::SegmentedProvider> {
        self.engine.as_segmented_mut()
    }

    /// Wrap a provider supplied by another module or downstream crate.
    pub fn from_provider(provider: impl VectorProvider + 'static) -> Self {
        Self {
            engine: Box::new(provider),
        }
    }

    /// Create the configured backend: the exhaustive embedded adapter (the
    /// default) or the HNSW graph. Unknown kinds refuse
    /// instead of silently selecting either.
    pub fn create(
        backend_kind: &str,
        dimension: usize,
        bits_per_dimension: usize,
    ) -> Result<Self, VectorError> {
        match backend_kind {
            EMBEDDED_TURBOVEC => embedded_turbovec::create(dimension, bits_per_dimension),
            crate::hnsw::HNSW => crate::hnsw::create(dimension),
            other => Err(VectorError::new(format!(
                "unknown vector backend {other:?}; available: {EMBEDDED_TURBOVEC}, {}",
                crate::hnsw::HNSW
            ))),
        }
    }

    /// Fit backend-owned construction state from a representative sample.
    /// The returned bytes can be copied unchanged into every shard manifest.
    pub fn fit_backend_config(
        backend_kind: &str,
        dimension: usize,
        bits_per_dimension: usize,
        sample: &[f32],
    ) -> Result<VectorBackendConfig, VectorError> {
        match backend_kind {
            EMBEDDED_TURBOVEC => {
                embedded_turbovec::fit_config(dimension, bits_per_dimension, sample)
            }
            // The graph scores FP32 rows and fits nothing: its shared config
            // is the default build parameters.
            crate::hnsw::HNSW => crate::hnsw::HnswConfig::default().backend_config(),
            other => Err(VectorError::new(format!(
                "cannot fit unavailable vector backend {other:?}"
            ))),
        }
    }

    /// Refuse a backend name this build does not serve, naming the ones it
    /// does. A node checks its own setting with this when it starts, so a
    /// misspelled `--vector-backend` stops the start instead of the first
    /// image that is read or written.
    pub fn check_available(backend_kind: &str) -> Result<(), VectorError> {
        match backend_kind {
            EMBEDDED_TURBOVEC | crate::hnsw::HNSW => Ok(()),
            other => Err(VectorError::new(format!(
                "unknown vector backend {other:?}; available: {EMBEDDED_TURBOVEC}, {}",
                crate::hnsw::HNSW
            ))),
        }
    }

    /// Construct an empty generation from opaque backend state.
    pub fn from_backend_config(
        dimension: usize,
        config: &VectorBackendConfig,
    ) -> Result<Self, VectorError> {
        match config.backend_kind.as_str() {
            EMBEDDED_TURBOVEC => embedded_turbovec::from_config(dimension, config),
            crate::hnsw::HNSW => crate::hnsw::from_config(dimension, config),
            other => Err(VectorError::new(format!(
                "cannot construct unavailable vector backend {other:?}"
            ))),
        }
    }

    /// Load one backend image. The manifest or configuration chooses the
    /// backend; file extensions are never used as dispatch.
    pub fn load(backend_kind: &str, path: &Path) -> Result<Self, VectorError> {
        let loaded = match backend_kind {
            EMBEDDED_TURBOVEC => embedded_turbovec::load(path),
            crate::hnsw::HNSW => crate::hnsw::load(path),
            other => {
                return Err(VectorError::new(format!(
                    "cannot load unavailable vector backend {other:?}"
                )))
            }
        };
        loaded.map_err(|error| name_other_backend(backend_kind, path, error))
    }

    /// Serve one backend image from its file through a memory map: the
    /// image stays on its pages, and `memory` keeps what scans arrange of
    /// them. A backend that scans its image in place spends none of it.
    /// Scores are bit for bit those of [`Self::load`]; the index is
    /// read-only, which is what a sealed segment is.
    pub fn load_mapped(
        backend_kind: &str,
        path: &Path,
        memory: &ScanMemory,
    ) -> Result<Self, VectorError> {
        match backend_kind {
            EMBEDDED_TURBOVEC => embedded_turbovec::load_mapped(path, memory),
            crate::hnsw::HNSW => crate::hnsw::load_mapped(path),
            other => Err(VectorError::new(format!(
                "cannot load unavailable vector backend {other:?}"
            ))),
        }
    }

    /// Whether this index serves from a mapped file ([`Self::load_mapped`]).
    pub fn is_mapped(&self) -> bool {
        self.engine.is_mapped()
    }

    /// See [`VectorProvider::unsealed_bytes`].
    pub fn unsealed_bytes(&self) -> u64 {
        self.engine.unsealed_bytes()
    }

    /// See [`VectorProvider::row_transcripts`].
    pub fn row_transcripts(
        &self,
        rows: Range<usize>,
        sink: &mut dyn FnMut(usize, &[u8]),
    ) -> Result<(), VectorError> {
        if rows.end > self.len() {
            return Err(VectorError::new(
                "row transcript range exceeds stored vectors",
            ));
        }
        checked_row_transcripts(rows, sink, |rows, sink| {
            self.engine.row_transcripts(rows, sink)
        })
    }

    /// See [`VectorProvider::row_transcript`].
    pub fn row_transcript(&self, row: usize) -> Result<Vec<u8>, VectorError> {
        let end = row
            .checked_add(1)
            .ok_or_else(|| VectorError::new("row transcript range overflow"))?;
        let mut out = None;
        self.row_transcripts(row..end, &mut |_, transcript| {
            out = Some(transcript.to_vec());
        })?;
        out.ok_or_else(|| VectorError::new(format!("row {row} produced no transcript")))
    }

    /// See [`VectorProvider::representation_materialized`].
    pub fn representation_materialized(&self) -> Option<bool> {
        self.engine.representation_materialized()
    }

    pub fn descriptor(&self) -> VectorBackendDescriptor {
        self.engine.descriptor()
    }

    pub fn backend_config(&self) -> Result<VectorBackendConfig, VectorError> {
        self.engine.backend_config()
    }

    pub fn len(&self) -> usize {
        self.engine.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn is_graph_linked(&self) -> bool {
        self.engine.is_graph_linked()
    }

    /// The row ranges that hold vectors, `(base, rows)` in row order. A
    /// single image is one range over its length; the segment layout
    /// lists its parts with an image, the frozen image, and the tail, so
    /// a sealed document-only segment's rows are absent.
    pub fn vector_rows(&self) -> Vec<(usize, usize)> {
        match self.as_segmented() {
            Some(segmented) => segmented.vector_rows(),
            None => vec![(0, self.len())],
        }
    }

    /// Whether a row holds a vector. A sealed segment of documents only
    /// counts in [`Self::len`] and holds none.
    pub fn holds_a_vector(&self) -> bool {
        self.vector_rows().iter().any(|(_, rows)| *rows != 0)
    }

    /// `(parts_total, parts_skipped)` across non-empty vector-bearing parts.
    pub fn part_counts(&self, allow: Option<Mask<'_>>) -> (u32, u32) {
        let mut total = 0u32;
        let mut skipped = 0u32;
        for (base, rows) in self.vector_rows() {
            if rows == 0 {
                continue;
            }
            total = total.saturating_add(1);
            if allow.is_some_and(|m| !m.any_in(base, base + rows)) {
                skipped = skipped.saturating_add(1);
            }
        }
        (total, skipped)
    }

    pub fn dimension(&self) -> Option<usize> {
        self.engine.dimension()
    }

    pub fn dim_opt(&self) -> Option<usize> {
        self.dimension()
    }

    pub fn bits_per_dimension(&self) -> Option<usize> {
        self.descriptor()
            .bits_per_dimension
            .map(|bits| bits as usize)
    }

    pub fn add(&mut self, vectors: &[f32], dimension: usize) -> Result<(), VectorError> {
        self.engine.add(vectors, dimension)
    }

    pub fn prepare(&mut self) -> Result<(), VectorError> {
        self.engine.prepare()
    }

    pub fn write(&self, path: &Path) -> Result<(), VectorError> {
        self.engine.write(path)
    }

    pub fn try_search(
        &self,
        queries: &[f32],
        k: usize,
        options: VectorSearchOptions<'_>,
    ) -> Result<VectorSearchResults, VectorError> {
        self.engine.search(queries, k, options)
    }

    pub fn search(
        &self,
        queries: &[f32],
        k: usize,
        options: VectorSearchOptions<'_>,
    ) -> VectorSearchResults {
        self.try_search(queries, k, options)
            .unwrap_or_else(|e| panic!("vector backend search failed: {e}"))
    }

    pub fn search_with_options(
        &self,
        queries: &[f32],
        k: usize,
        options: VectorSearchOptions<'_>,
    ) -> VectorSearchResults {
        self.search(queries, k, options)
    }

    pub fn search_unfiltered(&self, queries: &[f32], k: usize) -> VectorSearchResults {
        self.search(queries, k, VectorSearchOptions::new())
    }

    pub fn try_search_with_mask(
        &self,
        queries: &[f32],
        k: usize,
        allow: Option<&[bool]>,
    ) -> Result<VectorSearchResults, VectorError> {
        let mut options = VectorSearchOptions::new();
        options.allow = allow.map(Mask::Bools);
        self.try_search(queries, k, options)
    }

    pub fn try_search_streaming_controlled<F, C>(
        &self,
        queries: &[f32],
        options: VectorSearchOptions<'_>,
        mut sink: F,
        mut control: C,
    ) -> Result<VectorStreamSummary, VectorError>
    where
        F: FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        C: FnMut() -> VectorStreamControl,
    {
        self.engine
            .search_streaming_controlled(queries, options, &mut sink, &mut control)
    }

    /// Stream candidates at `chunk_rows` cadence (a positive multiple of 64
    /// rows on block-scanning providers), polling `control` before each chunk.
    pub fn try_search_streaming_chunked_controlled<F, C>(
        &self,
        queries: &[f32],
        options: VectorSearchOptions<'_>,
        chunk_rows: usize,
        mut sink: F,
        mut control: C,
    ) -> Result<VectorStreamSummary, VectorError>
    where
        F: FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        C: FnMut() -> VectorStreamControl,
    {
        self.engine.search_streaming_chunked_controlled(
            queries,
            options,
            chunk_rows,
            &mut sink,
            &mut control,
        )
    }
}

/// Product-wide coordinate validation. It deliberately does not expose a
/// backend helper: every provider receives the same finite, bounded f32
/// contract.
pub fn first_invalid_coordinate(values: &[f32], dimension: usize) -> Option<(usize, usize, f32)> {
    if dimension == 0 {
        return None;
    }
    values
        .iter()
        .copied()
        .enumerate()
        .find_map(|(flat, value)| {
            (!value.is_finite() || value.abs() >= 1.0e16).then_some((
                flat / dimension,
                flat % dimension,
                value,
            ))
        })
}

/// A load that failed because the image is of the other backend says so,
/// with the flag that serves it: a node takes its backend from its
/// settings, and a shard set up under another one stops its start.
fn name_other_backend(backend_kind: &str, path: &Path, error: VectorError) -> VectorError {
    let other = match crate::hnsw::image::starts_as_image(path) {
        Ok(true) if backend_kind != crate::hnsw::HNSW => crate::hnsw::HNSW,
        Ok(false) if backend_kind == crate::hnsw::HNSW => EMBEDDED_TURBOVEC,
        _ => return error,
    };
    VectorError::new(format!(
        "{error} The node runs the {backend_kind:?} vector backend, and this image is not one of \
         its own; if the shard was set up with {other:?}, start the node with \
         --vector-backend={other}."
    ))
}
