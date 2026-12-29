//! A live floor never steers a shard's walk, underfilled shard handling, and stream deduplication.

use super::*;

use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use pipestream_search::coordinator::RequestFilters;
use pipestream_search::harness::serve_node;
use pipestream_search::harness::staged_scan::{staged_scan_index, ScanStage};
use pipestream_search::hnsw::{BuildMode, HnswIndex};
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::vector::{
    FilterRegimeCounts, VectorBackendConfig, VectorBackendDescriptor, VectorError, VectorProvider,
    VectorSearchOptions, VectorSearchResults, VectorStreamBatch, VectorStreamControl,
    VectorStreamEndReason, VectorStreamSummary,
};

const LOCAL_DIM: usize = 16;
const K: u32 = 32;

fn query() -> Vec<f32> {
    let mut q = vec![0.0_f32; LOCAL_DIM];
    q[0] = 1.0;
    q
}

fn shared_cfg() -> HnswConfig {
    HnswConfig {
        m: 12,
        ef_construction: 64,
        build_mode: BuildMode::FixedOrder,
        seed: 0x7200,
        ..HnswConfig::default()
    }
}

/// A one-image HNSW shard at `offset`, held by `stage` when one is given.
fn hnsw_shard(vectors: &[f32], offset: u64, stage: Option<Arc<ScanStage>>) -> NodeServiceImpl {
    let backend_cfg = shared_cfg().backend_config().unwrap();
    let mut index = VectorIndex::from_backend_config(LOCAL_DIM, &backend_cfg).unwrap();
    if !vectors.is_empty() {
        index.add(vectors, LOCAL_DIM).unwrap();
    }
    index.prepare().unwrap();
    let index = match stage {
        Some(stage) => staged_scan_index(index, stage),
        None => index,
    };
    NodeServiceImpl::new(
        Some(index),
        NodeConfig {
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            slot_offset: offset,
            ..Default::default()
        },
    )
}

fn pruning(k: u32, greediness: u32, clamp_min: u32) -> RequestFilters {
    RequestFilters {
        floor_prune: Some(true),
        floor_k: Some(k),
        floor_greediness_ppm: Some(greediness),
        floor_clamp_min: Some(clamp_min),
        ..Default::default()
    }
}

/// The baseline (`floor_prune = None`) against `gateK` (`g = 0`) and
/// `clamp` (`g = 500_000`): the hot shard's floor reaches the cold shard
/// while it walks, yet the cold shard's walk is the baseline walk hop for
/// hop, because a walk prunes only against its own shard's deterministic
/// floor. The live floor only keeps the cold shard's rows from leaving.
async fn a_live_floor_never_steers_the_cold_shard(coordinator: &CoordinatorServiceImpl) {
    let q = query();
    let base = coordinator
        .fanout_stream_search("fp-off", &q, K, None, &RequestFilters::default())
        .await
        .unwrap();
    assert_eq!(base.hits.len(), K as usize);
    assert_eq!(base.shards_floor_pruned, 0);
    for greediness in [0u32, 500_000u32] {
        let filters = pruning(K, greediness, 8);
        let pruned = coordinator
            .fanout_stream_search("fp-on", &q, K, None, &filters)
            .await
            .unwrap();
        assert_eq!(pruned.hits.len(), K as usize, "g={greediness}");
        assert_eq!(
            pruned.hits.iter().map(|h| h.vector_id).collect::<Vec<_>>(),
            base.hits.iter().map(|h| h.vector_id).collect::<Vec<_>>(),
            "g={greediness}"
        );
        assert_eq!(
            pruned.shards_floor_pruned, 0,
            "a one-segment shard has no local floor to prune against (g={greediness})"
        );
        assert_eq!(
            pruned.summaries[1].blocks_scanned, base.summaries[1].blocks_scanned,
            "the live floor must not change the cold shard's walk (g={greediness})"
        );
        assert_eq!(pruned.summaries[1].emitted, 0, "g={greediness}");
        assert!(pruned.summaries[2].certified());
        assert_eq!(pruned.summaries[2].emitted, 0);
    }
}

/// An underfilled corpus (`k = 2_000` > 768 rows): no floor is published
/// and every live row is returned.
async fn an_underfilled_corpus_returns_every_row(coordinator: &CoordinatorServiceImpl) {
    let underfilled = coordinator
        .fanout_stream_search(
            "fp-underfilled",
            &query(),
            2_000,
            None,
            &pruning(2_000, 500_000, 8),
        )
        .await
        .unwrap();
    assert_eq!(underfilled.floors_sent, 0);
    assert_eq!(underfilled.shards_floor_pruned, 0);
    assert_eq!(underfilled.hits.len(), 256 + 512);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_floor_filters_a_cold_shard_and_an_underfilled_corpus_returns_everything() {
    // Shard 0 (hot, 256 rows): scores in ~[2.5, 5.05].
    let mut hot = unit_vectors(256, LOCAL_DIM, 0x7201);
    for r in 0..256 {
        hot[r * LOCAL_DIM] = 2.5 + (r as f32) * 0.01;
    }
    // Shard 1 (cold, 512 rows, held before its first row until Shard 0's
    // floor reaches it): negative scores in [-5.06, -2.5].
    let mut cold = unit_vectors(512, LOCAL_DIM, 0x7202);
    for r in 0..512 {
        cold[r * LOCAL_DIM] = -2.5 - (r as f32) * 0.005;
    }
    // Shard 2: an empty participant.
    let cold_stage = Arc::new(ScanStage::default());
    cold_stage.hold_for_floor(true);
    let cold_shard = hnsw_shard(&cold, 1_000, Some(Arc::clone(&cold_stage)));
    let (addr_hot, h0) = serve_node(hnsw_shard(&hot, 0, None)).await;
    let (addr_cold, h1) = serve_node(cold_shard).await;
    let (addr_empty, h2) = serve_node(hnsw_shard(&[], 2_000, None)).await;
    let coordinator = CoordinatorServiceImpl::new(vec![addr_hot, addr_cold, addr_empty])
        .with_stream_search(true)
        .with_stream_hnsw(true)
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);

    a_live_floor_never_steers_the_cold_shard(&coordinator).await;
    // With no floor to wait for, the cold shard is not held.
    cold_stage.hold_for_floor(false);
    an_underfilled_corpus_returns_every_row(&coordinator).await;

    h0.abort();
    h1.abort();
    h2.abort();
}

/// Streams `spam_copies` copies of one row at `spam_score` and nothing else.
struct DupStreamProvider {
    inner: HnswIndex,
    spam_copies: usize,
    spam_score: f32,
}

impl VectorProvider for DupStreamProvider {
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
        self.inner.dimension()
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
    fn search(
        &self,
        queries: &[f32],
        k: usize,
        options: VectorSearchOptions<'_>,
    ) -> Result<VectorSearchResults, VectorError> {
        self.inner.search(queries, k, options)
    }
    fn search_streaming_controlled(
        &self,
        _queries: &[f32],
        _options: VectorSearchOptions<'_>,
        sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        _control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Result<VectorStreamSummary, VectorError> {
        let scores = vec![self.spam_score; self.spam_copies];
        let slots = vec![0i64; self.spam_copies];
        let _ = sink(&VectorStreamBatch {
            query_index: 0,
            block_base: 0,
            scores: &scores,
            slots: &slots,
            opportunistic: false,
        });
        Ok(VectorStreamSummary {
            query_count: 1,
            emitted: self.spam_copies,
            units_scanned: 1,
            completed: true,
            end_reason: VectorStreamEndReason::Exhausted,
            parts: Default::default(),
            regimes: FilterRegimeCounts::default(),
            tail_enumerated_rows: 0,
            patience_stopped: 0,
            floor_pruned: 0,
            rows_scanned: self.spam_copies,
            local_kth: None,
        })
    }
    fn row_transcripts(
        &self,
        rows: Range<usize>,
        sink: &mut dyn FnMut(usize, &[u8]),
    ) -> Result<(), VectorError> {
        self.inner.row_transcripts(rows, sink)
    }
}

/// Duplicate `(shard, vector_id)` stream emissions cannot manufacture `k`
/// heap entries or publish a bogus floor that drops another shard's hits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplicate_stream_emissions_cannot_crowd_out_another_shard() {
    let mut dup_inner = HnswIndex::new(LOCAL_DIM, shared_cfg()).unwrap();
    dup_inner
        .add(&unit_vectors(1, LOCAL_DIM, 0x7298), LOCAL_DIM)
        .unwrap();
    dup_inner.prepare().unwrap();
    let dup_node = NodeServiceImpl::new(
        Some(VectorIndex::from_provider(DupStreamProvider {
            inner: dup_inner,
            spam_copies: 8,
            spam_score: 100.0,
        })),
        NodeConfig {
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            slot_offset: 42,
            ..Default::default()
        },
    );
    let (dup_addr, dup_handle) = serve_node(dup_node).await;
    let real = hnsw_shard(&unit_vectors(256, LOCAL_DIM, 0x7299), 5_000, None);
    let (real_addr, real_handle) = serve_node(real).await;

    let dedup_coord = CoordinatorServiceImpl::new(vec![dup_addr, real_addr])
        .with_stream_search(true)
        .with_stream_hnsw(true)
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
    let filters = pruning(4, 1_000_000, 1);
    let dedup_res = dedup_coord
        .fanout_stream_search("dedup-stream", &query(), 4, None, &filters)
        .await
        .unwrap();
    // Without deduplication, 8 copies of `(42, 100.0)` would fill the k=4 heap
    // with 4 copies of id 42 and leave no room for the real shard's hits.
    assert_eq!(dedup_res.hits.len(), 4);
    assert_eq!(
        dedup_res.hits.iter().filter(|h| h.vector_id == 42).count(),
        1,
        "duplicate (shard, vector_id) emissions must be deduplicated in heap"
    );
    assert_eq!(
        dedup_res
            .hits
            .iter()
            .filter(|h| h.vector_id >= 5_000)
            .count(),
        3,
        "real lower-scoring hits from shard 1 must survive duplicate spam on shard 0"
    );

    dup_handle.abort();
    real_handle.abort();
}
