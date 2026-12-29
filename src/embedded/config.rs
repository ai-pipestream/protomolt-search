//! Embedded runtime configuration and its startup error.

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use tonic::Status;

use crate::analyzer::NATIVE_ANALYSIS_BACKEND;
use crate::bm25::Bm25Params;
use crate::coordinator::{FanoutLimits, DEFAULT_MAX_K, DEFAULT_MAX_RERANK_BYTES};
use crate::node::NodeConfig;
use crate::quality::DenseQualityProfile;

/// One private shard in an embedded runtime.
#[derive(Clone, Debug)]
pub struct EmbeddedShardConfig {
    /// The ordinary node configuration. Embedded startup accepts only the
    /// native analyzer (or no value, which is resolved to native).
    pub node: NodeConfig,
}

impl EmbeddedShardConfig {
    /// A purely in-memory shard. [`EmbeddedSearch::flush_all`] reports it as
    /// unwritten, matching `NodeService.Flush`.
    ///
    /// [`EmbeddedSearch::flush_all`]: super::EmbeddedSearch::flush_all
    pub fn in_memory(slot_offset: u64) -> Self {
        let node = NodeConfig {
            slot_offset,
            analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            ..NodeConfig::default()
        };
        Self { node }
    }

    /// A persisted shard with WAL enabled. Opening an absent path creates an
    /// empty generation on first ingest/flush; opening an existing path loads
    /// its active snapshot and sidecars.
    pub fn persistent(path: impl Into<PathBuf>, slot_offset: u64) -> Self {
        let node = NodeConfig {
            slot_offset,
            index_path: Some(path.into()),
            analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            wal: true,
            ..NodeConfig::default()
        };
        Self { node }
    }

    /// Declare the embedding this shard's vector field holds. Every vector
    /// read names an embedding model, and a shard that declares none
    /// refuses them all, so a shard that serves vectors needs this.
    pub fn with_vector_embedding(mut self, embedding: crate::pb::VectorEmbedding) -> Self {
        self.node.vector_embedding = Some(embedding);
        self
    }
}

/// Runtime-wide search settings. Shard field tables in
/// [`EmbeddedShardConfig::node`] are the schema consumed by ordinary and
/// descriptor-mapped ingest.
#[derive(Clone, Debug)]
pub struct EmbeddedSearchConfig {
    pub shards: Vec<EmbeddedShardConfig>,
    /// One collection-wide authority, independent of the physical shard paths.
    /// Absent disables logical document acceptance.
    pub document_catalog: Option<EmbeddedDocumentCatalogConfig>,
    pub bm25_params: Bm25Params,
    pub stream_search: bool,
    /// Under `stream_search`, stream searches that walk an HNSW graph too.
    pub stream_hnsw: bool,
    pub bm25_stream: bool,
    pub max_k: u32,
    pub max_rerank_bytes: u64,
    /// What all streamed searches of the engine may hold together for the
    /// document identities and texts of the rows they collect, past the first
    /// MiB of each. A search that finds no room is refused.
    pub result_memory_bytes: u64,
    pub fanout_limits: FanoutLimits,
    /// Whether a request that does not say accepts a `QUERY_STATUS_WARN`
    /// answer without a shard its safety timeout ended.
    pub allow_partial_results: bool,
    pub phrase_index: Option<Arc<crate::phrases::PhraseIndex>>,
    pub dense_quality_profile: Option<DenseQualityProfile>,
    pub topology_generation: u64,
}

impl EmbeddedSearchConfig {
    pub fn new(shards: Vec<EmbeddedShardConfig>) -> Self {
        Self {
            shards,
            document_catalog: None,
            bm25_params: Bm25Params::default(),
            stream_search: crate::coordinator::STREAM_SEARCH_BY_DEFAULT,
            stream_hnsw: crate::coordinator::STREAM_HNSW_BY_DEFAULT,
            bm25_stream: crate::coordinator::BM25_STREAM_BY_DEFAULT,
            max_k: DEFAULT_MAX_K,
            max_rerank_bytes: DEFAULT_MAX_RERANK_BYTES,
            result_memory_bytes: crate::coordinator::DEFAULT_RESULT_MEMORY_BYTES,
            fanout_limits: FanoutLimits::default(),
            allow_partial_results: true,
            phrase_index: None,
            dense_quality_profile: None,
            topology_generation: 0,
        }
    }

    pub fn single(shard: EmbeddedShardConfig) -> Self {
        Self::new(vec![shard])
    }
}

/// Local source/version storage. A persistent path must have an existing parent
/// directory and must remain stable when shard layouts or index generations change.
#[derive(Clone, Debug)]
pub struct EmbeddedDocumentCatalogConfig {
    pub collection: String,
    /// None explicitly selects volatile storage; receipts report durable=false.
    pub path: Option<PathBuf>,
}

/// Startup/configuration failures are separate from RPC failures so a host
/// bridge can distinguish an unusable local generation from a bad request.
#[derive(Debug)]
pub enum EmbeddedError {
    InvalidConfig(String),
    ExistingData(PathBuf),
    OpenShard { shard: usize, message: String },
    Rpc(Status),
}

impl fmt::Display for EmbeddedError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(message) => formatter.write_str(message),
            Self::ExistingData(path) => write!(
                formatter,
                "refusing to create an embedded shard over existing data at {}",
                path.display()
            ),
            Self::OpenShard { shard, message } => {
                write!(formatter, "open embedded shard {shard}: {message}")
            }
            Self::Rpc(status) => write!(formatter, "embedded search RPC: {status}"),
        }
    }
}

impl std::error::Error for EmbeddedError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Rpc(status) => Some(status),
            _ => None,
        }
    }
}

impl From<Status> for EmbeddedError {
    fn from(status: Status) -> Self {
        Self::Rpc(status)
    }
}
