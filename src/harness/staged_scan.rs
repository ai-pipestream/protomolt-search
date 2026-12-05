//! A vector provider whose streaming scan a test stages: it wraps a real
//! image and holds the scan at a named point until the stream itself
//! delivers the event the test is about, so no test waits on a clock.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::vector::{
    VectorBackendConfig, VectorBackendDescriptor, VectorError, VectorIndex, VectorProvider,
    VectorSearchOptions, VectorSearchResults, VectorStreamBatch, VectorStreamControl,
    VectorStreamSummary,
};

/// The switches a test holds on a staged scan.
#[derive(Default)]
pub struct ScanStage {
    hold_for_floor: AtomicBool,
}

impl ScanStage {
    /// Hold every following scan before its first row until the stream's
    /// control raises the floor or stops it. Switch it off for a query that
    /// publishes no floor.
    pub fn hold_for_floor(&self, on: bool) {
        self.hold_for_floor.store(on, Ordering::Release);
    }

    /// The control decision that released a held scan, for the scan to
    /// apply at its first poll; `None` when nothing was held, or the test
    /// switched the hold off while the scan waited.
    fn await_floor(
        &self,
        control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Option<VectorStreamControl> {
        while self.hold_for_floor.load(Ordering::Acquire) {
            match control() {
                VectorStreamControl::Continue => std::thread::yield_now(),
                decided => return Some(decided),
            }
        }
        None
    }
}

struct StagedScan {
    inner: VectorIndex,
    stage: Arc<ScanStage>,
}

/// Wrap `inner` so its streaming scans obey `stage`; everything else is the
/// inner image's own answer.
pub fn staged_scan_index(inner: VectorIndex, stage: Arc<ScanStage>) -> VectorIndex {
    VectorIndex::from_provider(StagedScan { inner, stage })
}

impl VectorProvider for StagedScan {
    fn descriptor(&self) -> VectorBackendDescriptor {
        self.inner.descriptor()
    }

    fn backend_config(&self) -> Result<VectorBackendConfig, VectorError> {
        self.inner.backend_config()
    }

    fn len(&self) -> usize {
        self.inner.len()
    }

    fn dimension(&self) -> Option<usize> {
        self.inner.dim_opt()
    }

    fn add(&mut self, vectors: &[f32], dimension: usize) -> Result<(), VectorError> {
        self.inner.add(vectors, dimension)
    }

    fn prepare(&mut self) -> Result<(), VectorError> {
        self.inner.prepare()
    }

    fn write(&self, path: &Path) -> Result<(), VectorError> {
        self.inner.write(path)
    }

    fn is_graph_linked(&self) -> bool {
        self.inner.is_graph_linked()
    }

    fn row_transcripts(
        &self,
        rows: std::ops::Range<usize>,
        sink: &mut dyn FnMut(usize, &[u8]),
    ) -> Result<(), VectorError> {
        self.inner.row_transcripts(rows, sink)
    }

    fn search(
        &self,
        queries: &[f32],
        k: usize,
        options: VectorSearchOptions<'_>,
    ) -> Result<VectorSearchResults, VectorError> {
        self.inner.try_search(queries, k, options)
    }

    fn search_streaming_controlled(
        &self,
        queries: &[f32],
        options: VectorSearchOptions<'_>,
        sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Result<VectorStreamSummary, VectorError> {
        let mut released = self.stage.await_floor(control);
        let mut staged = || released.take().unwrap_or_else(&mut *control);
        self.inner
            .try_search_streaming_controlled(queries, options, sink, &mut staged)
    }
}
