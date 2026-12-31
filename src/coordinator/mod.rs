//! Coordinator service and public query interfaces.

mod access;
mod aggregate_fanout;
mod aggregate_plan;
mod boolean;
mod boost;
mod browse;
mod builders;
#[cfg(test)]
mod candidate_fetch_tests;
mod cascade;
#[cfg(test)]
mod closing_read_tests;
mod clustered;
mod dense_execution;
mod dense_optimize;
mod every_column;
mod expand_parents;
mod filters;
mod fleet_readiness;
mod floor_mode;
#[cfg(all(test, feature = "net"))]
mod hanging_shard_tests;
mod health_ledger;
mod hybrid;
mod hybrid_context;
mod hybrid_decomposed;
mod hybrid_reduce;
#[cfg(test)]
mod hybrid_tests;
pub(crate) mod ingest;
mod leaf_clause;
mod lexical;
mod lexical_context;
mod lexical_fused;
mod lexical_fused_plan;
mod lexical_leg;
mod lexical_reduce;
mod lexical_round;
#[cfg(test)]
mod lexical_round_tests;
mod lexical_stats;
mod lexical_stream;
#[cfg(test)]
mod lexical_stream_tests;
mod lineage;
#[cfg(test)]
mod lineage_read_tests;
mod membership;
mod membership_bitmaps;
mod opportunistic;
mod phrase;
mod placement;
mod query_progress;
#[cfg(test)]
mod query_stream_identity_tests;
mod request_entry;
mod request_policy;
mod request_scope;
pub(crate) use request_scope::{RequestScope, RunKept};
mod rerank_candidates;
mod rescore;
mod result_memory;
mod results;
mod row_hash;
mod rpc;
mod rpc_hybrid;
mod rpc_lexical;
mod rpc_query;
mod rpc_query_stream;
#[cfg(test)]
mod scoped_fold_tests;
mod sent_again;
mod shard_asks;
mod signals;
mod start_over;
#[cfg(test)]
mod stream_cancel_tests;
mod stream_collapse;
#[cfg(test)]
mod stream_mask_tests;
#[cfg(test)]
pub(crate) use stream_transport::open_hooks;
mod stream_run;
mod stream_search;
mod stream_transport;
mod suggest;
mod topology;
mod turbo;
#[cfg(test)]
mod unsigned_aggregate_tests;
mod values;
mod variants;
mod vector_collapse;
mod vector_fanout;
#[cfg(test)]
mod vector_field_read_tests;
mod vector_rows;
mod write_parts;
mod written_shards;

#[doc(hidden)]
pub use dense_execution::dense_policy_drifts;
pub(crate) use leaf_clause::{Expansions, LeafClause};
#[doc(hidden)]
pub use membership_bitmaps::membership_id_decodes;
pub(crate) use request_entry::{KeptRows, ShardReport};
pub(crate) use result_memory::ResultHold;
pub use result_memory::{ResultMemory, ResultMemoryUse, DEFAULT_RESULT_MEMORY_BYTES};
#[cfg(all(test, feature = "net"))]
pub(crate) use rpc::preview_snippet;
#[cfg(feature = "net")]
pub(crate) use rpc::{MAX_PREVIEW_IDS, PREVIEW_CHARS};
pub(crate) use shard_asks::Refused;
pub(crate) use vector_rows::ShardVectorRowProbe;

use crate::stats_identity::StatsClaim;
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use tokio::sync::{mpsc, watch};
use tokio_stream::wrappers::ReceiverStream;
#[cfg(feature = "net")]
use tonic::transport::Endpoint;
use tonic::{Request, Response, Status, Streaming};

use crate::bm25::{Bm25Params, CorpusStats};
#[cfg(feature = "net")]
use crate::clustered_turbovec::{
    ClusteredCandidateEvent, ClusteredLabelFilter, ClusteredTurboVecBackend,
};
use crate::fusion::{self, Leg};
#[cfg(feature = "net")]
use crate::http2::Channel;
use crate::merge::{cmp_hits, merge_topk, FloorTracker, MergedHit};
use crate::metrics::Route;
use crate::pb::search_service_server::{SearchService, SearchServiceServer};
use crate::pb::{
    bm25_query_stream_request, bm25_query_stream_response, Bm25QueryResponse,
    Bm25QueryStreamRequest, Bm25QueryStreamResponse,
};
use crate::pb::{
    search_shard_request, search_shard_response, AbortTopologyCutoverRequest,
    AbortTopologyCutoverResponse, Bm25Hit, Bm25QueryRequest, Bm25RescoreRequest, Bm25SearchRequest,
    Bm25SearchResponse, BroadcastVectorBackendRequest, BroadcastVectorBackendResponse, CascadeHit,
    ClusterHealthRequest, ClusterHealthResponse, ClusteredVectorHealth,
    ConfigureVectorBackendRequest, ExactVectorRescoreRequest, FloorUpdate,
    FreezeTopologyWritesRequest, FreezeTopologyWritesResponse, FusionMode, HealthRequest,
    HybridDebug, HybridHit, HybridSearchRequest, HybridSearchResponse, HybridShardDebug,
    HybridShardRequest, ParentGroup, PublishTopologyRequest, PublishTopologyResponse,
    RoutedIngestMappedRequest, RoutedIngestMappedResponse, ScoredHit, SearchRequest,
    SearchResponse, SearchShardDone, SearchShardRequest, SearchShardResponse, ShardHealth,
    ShardLegsRequest, ShardScanStats, StartShardSearch, StartStreamSearch, StopStreamSearch,
    StreamSearchRequest, StreamSearchResponse, StreamSearchSummary, TermStatsRequest,
    VectorBackendApplyResult, VectorRescoreRequest,
};
use crate::pb::{
    search_variant, InterleaveTeam, Interleaving, RankedHit, RankingDiff, VariantResult,
    VariantSearchRequest, VariantSearchResponse,
};
use crate::pb::{stream_search_request, stream_search_response};
use crate::rankdiff;

pub use crate::query_status::MAX_TIMEOUT_MS;
pub(crate) use aggregate_plan::compile_aggregations;
pub(crate) use aggregate_plan::compile_projections;
use aggregate_plan::merge_cardinality;
use aggregate_plan::merge_column_stats;
pub(crate) use aggregate_plan::merge_facet_counts;
use aggregate_plan::merge_range_counts;
use aggregate_plan::nearest_percentile_rank;
use aggregate_plan::refuse_unknown_filter_leaves;
use aggregate_plan::refuse_unknown_geo_columns;
pub(crate) use aggregate_plan::AggMerge;
use aggregate_plan::AggregatedHits;
pub(crate) use aggregate_plan::CompiledAggregate;
use aggregate_plan::FacetedHits;
pub use aggregate_plan::FetchedValues;
pub(crate) use aggregate_plan::PctMerge;
use aggregate_plan::RoundPrune;
pub use browse::BrowseAfter;
pub use browse::BrowseRows;
use dense_execution::provider_mismatch_of;
pub(crate) use dense_execution::ExactRerankScores;
pub(crate) use dense_execution::{
    clustered_scan_execution, dense_status, plan_is_staged, DenseRequestKey, DenseRouteMode,
    DenseScanExecution, DenseTransport,
};
pub use dense_execution::{
    FleetVectorIdentity, BM25_STREAM_BY_DEFAULT, STREAM_HNSW_BY_DEFAULT, STREAM_SEARCH_BY_DEFAULT,
};
pub(crate) use expand_parents::ExpandMerge;
pub use expand_parents::{ExpandedDocument, ExpandedPage};
use filters::mark_known;
pub(crate) use filters::BooleanFanout;
pub(crate) use filters::BooleanFanoutPlan;
use filters::FilterKnown;
pub use filters::MembershipSet;
pub(crate) use filters::PercentileScope;
pub use filters::{RequestFilters, RowsSince};
pub use fleet_readiness::FleetReadiness;
pub use hybrid_context::{CascadeQuery, HybridQuery};
use lexical_context::LexicalExpansions;
pub use lexical_context::{FlatLexicalQuery, FusedLexicalQuery};
use lexical_context::{FlatRound, FusedRound, RoundTiming};
use lexical_stats::analyze_query;
use lexical_stats::FusedGlobals;
use lexical_stream::floor_token;
pub(crate) use lexical_stream::is_stale_stats;
use lexical_stream::stream_bm25_shard;
use lexical_stream::Bm25StreamHeap;
use placement::PlacementRouter;
use placement::PlanCounter;
#[cfg(test)]
use query_progress::query_stream_content_fingerprint;
use query_progress::query_stream_revision;
use query_progress::QueryProgress;
use query_progress::QueryProgressPublisher;
use results::count_shards_floor_pruned;
use results::summed_filter_regimes;
use results::summed_segments;
use results::summed_tail_enumerated_rows;
pub use results::CollapseStreamResult;
pub use results::FanoutResult;
pub use results::HybridLegs;
pub use results::StreamFanoutResult;
#[cfg(feature = "net")]
use results::StreamHeapEntry;
use results::{
    beam_doublings, entry_restarts, summed_patience_stopped, widenings_at_once, widenings_skipped,
    widest_beam,
};
use shard_asks::ShardCall;
pub(crate) use stream_transport::StreamFanout;
pub(crate) use stream_transport::StreamOpen;
pub(crate) use stream_transport::{closed_after_summary, Inbound};
pub(crate) use stream_transport::{relayed_scores, Together};
pub use suggest::DEFAULT_PREFIX_EXPANSIONS;
pub use suggest::DEFAULT_SUGGEST_LIMIT;
pub use suggest::DEFAULT_SUGGEST_SCAN;
pub use suggest::DEFAULT_TERM_SUGGEST_LIMIT;
pub use suggest::MAX_PREFIX_EXPANSIONS;
pub use suggest::MAX_SUGGEST_LIMIT;
pub use suggest::MAX_SUGGEST_SCAN;
pub use suggest::MAX_TERM_SUGGEST_EDITS;
#[cfg(test)]
use topology::build_topology;
pub use topology::stable_routing_hash;
pub use topology::TopologyRoute;
pub(crate) use topology::UnansweredFreeze;
pub use topology::{check_shard_map, shard_map_routes};
use topology::{CoordinatorTopology, CutoverLease, PendingCutover};
pub(crate) use variants::check_max_variant_arms;
use variants::diff_against;
use variants::variant_text;
pub use variants::MAX_VARIANT_ARMS;

/// Default distinct-value cap for `CARDINALITY` aggregations when unspecified.
pub(crate) const DEFAULT_MAX_DISTINCT: u32 = 100_000;

/// Process-unique request id counter for coordinator-assigned ids.
static REQUEST_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Default hard cap on any client-facing `k` (`--max-k` overrides).
/// Bounds the coordinator's heap and keeps the shared floor rising: an
/// unbounded k would hold the floor at -inf and stream every shard dry.
pub const DEFAULT_MAX_K: u32 = 10_000;

/// Candidate IDs per rescore call (`Bm25Rescore`, `VectorRescore`) when scoring
/// a Boolean clause over surviving IDs, pipelining wire transfer with shard work
/// independently of `max_k`.
pub const DEFAULT_SIGNAL_BATCH: u32 = 10_000;

pub const DEFAULT_MAX_RERANK_BYTES: u64 = 256 * 1024 * 1024;

/// The safety timeout a shard and a whole request run under unless the
/// configuration or the request says otherwise.
pub const DEFAULT_SAFETY_TIMEOUT: Duration = Duration::from_millis(120_000);

/// Per-shard timing controls for the fan-out.
#[derive(Debug, Clone, Copy)]
pub struct FanoutLimits {
    /// The safety timeout on one shard's whole part of a fan-out (primary
    /// and any hedge). It is the only clock that ends a shard's work: a
    /// shard it ends is reported as `SHARD_TIMEOUT`, with the rows it had
    /// already streamed kept, or fails the query when the request refuses
    /// a partial answer.
    pub shard_timeout: Duration,
    /// The safety timeout on a whole request. Its fan-outs stop a little
    /// before it, so the response can still be assembled.
    pub query_timeout: Duration,
    /// How long a search under remembered statistics waits to hear that a
    /// shard it takes no row from has not changed. One that says nothing in
    /// this time is treated as one that cannot be reached: its remembered
    /// counts stay in use and it is not lost to the search.
    pub version_check_timeout: Duration,
    /// How long to wait on the primary before opening the identical
    /// search on the shard's replica and racing the two. Only acts on
    /// shards that have a replica configured.
    pub hedge_delay: Option<Duration>,
}

impl Default for FanoutLimits {
    fn default() -> Self {
        Self {
            shard_timeout: DEFAULT_SAFETY_TIMEOUT,
            query_timeout: DEFAULT_SAFETY_TIMEOUT,
            version_check_timeout: crate::version_check::DEFAULT_VERSION_CHECK_TIMEOUT,
            hedge_delay: None,
        }
    }
}

/// The coordinator gRPC service.
///
/// Every request snapshots one immutable topology generation. A coordinator
/// may keep its construction-time map or publish newer hot generations.
/// Connections are pooled: one lazily-established HTTP/2 channel per node
/// address, multiplexing every concurrent query and reconnecting on its own
/// after a node restart.
#[derive(Clone)]
pub struct CoordinatorServiceImpl {
    /// Node addresses in `http://host:port` form, in stable shard order
    /// (index in this list is the shard index used for tie-breaking).
    node_addrs: Vec<String>,
    /// Collection served by this coordinator (empty for the unnamed single
    /// dataset); mismatched requests and nodes are refused.
    collection: String,
    /// Public paging tokens share a key across clones, including hot snapshots.
    cursor_signer: Arc<crate::query_cursor::CursorSigner>,
    /// TLS material for shard channels; `None` falls back to process-wide TLS
    /// when installed, or plaintext otherwise.
    client_tls: Option<crate::security::ClientTls>,
    /// The key that signs UDP floor and cancel datagrams; without one
    /// the datagrams are plain, which a node accepts on loopback only.
    udp_hmac_key: Option<crate::security::UdpKey>,
    /// Optional replica address per shard (same data, exact same
    /// results), the target for hedged retries.
    replica_addrs: Vec<Option<String>>,
    /// Lexical analysis backend for query analysis in Bm25Search.
    analysis_addr: Option<String>,
    /// BM25 tuning sent to every shard (identical scoring everywhere).
    bm25_params: Bm25Params,
    /// Safety timeouts and hedging controls.
    limits: FanoutLimits,
    /// What a request that does not say gets when a shard cannot answer:
    /// the other shards' rows under `WARN`, or a failed query.
    allow_partial_results: bool,
    /// The scope of the public request this clone serves; absent outside
    /// one, where every fan-out is strict.
    request_scope: Option<Arc<request_scope::RequestScope>>,
    /// What becomes of a shard's word that it lacks rows, outside a request.
    outside_a_request: crate::rows_coming_back::OutsideARequest,
    /// Shards a query found unhealthy, shared across clones.
    health: Arc<health_ledger::HealthLedger>,
    /// Serve `SearchService.Search` over the streaming protocol
    /// (`fanout_stream_search`) instead of the per-shard top-k fan-out.
    stream_search: bool,
    /// Under `stream_search`, stream searches that walk an HNSW graph too.
    stream_hnsw: bool,
    /// A streamed `SEEDED_CAP` search measures its cap by a seed pass, not
    /// from its streams' first beams.
    stream_seed_pass: bool,
    /// Run `Bm25Search` over the exact `Bm25QueryStream` candidate protocol
    /// instead of unary per-shard top-k rounds, verifying score-space
    /// fingerprints and completion certificates across all shards.
    bm25_stream: bool,
    /// Runtime knobs (`max_k`, hedge delay, shard pruning, signal batch) read
    /// at request time and shared across clones of this coordinator.
    knobs: Arc<crate::diagnostics::Knobs>,
    /// Hard request-wide logical FP32 row-byte bound for reranking.
    max_rerank_bytes: u64,
    /// What the streamed searches of this process hold for their rows.
    result_memory: ResultMemory,
    /// One reusable channel per address, created on first use.
    links: Arc<Mutex<HashMap<String, crate::link::NodeLink>>>,
    /// Whether a channel cache miss may create a network connection. The
    /// embedded runtime preloads every shard channel and keeps this false,
    /// making a missing channel a hard error instead of a possible egress.
    allow_network: bool,
    /// Lazily bound UDP socket for the typed stream-signal fast lane (`None`
    /// when the bind failed; signals then ride the gRPC streams alone).
    floor_socket: Arc<std::sync::OnceLock<Option<Arc<std::net::UdpSocket>>>>,
    /// Resolved UDP floor target per node address (`None` =
    /// unresolvable), cached on first use. IPv4 preferred.
    floor_targets: Arc<Mutex<HashMap<String, Option<std::net::SocketAddr>>>>,
    /// Cached vector row count per shard address from `GetVectorBackend` for
    /// computing each shard's proportional `floor_share_ppm` ascent gate.
    shard_vector_rows: Arc<Mutex<HashMap<String, u64>>>,
    /// Per-node BM25 term-stat shares, keyed by each node's
    /// `stats_epoch` (src/stats_cache.rs). Sound because the nodes
    /// enforce the epoch claim on every scoring request built from it.
    stats_cache: Arc<crate::stats_cache::StatsCache>,
    /// The shards this request's filter rules out, on the reader that scores
    /// its candidates. Only these may stay silent about their counts.
    ruled_out: Option<Arc<crate::placement::ShardMask>>,
    /// Of those, the ones that did not say how they stand when this request
    /// pinned its versions, each with the counts remembered of it then. It asks
    /// them nothing more that it can do without.
    unheard: Option<Arc<Vec<Option<crate::stats_cache::HeldCounts>>>>,
    /// The words this request lists from the shards' dictionaries, read with the
    /// versions it pins.
    prefix_lookups: Arc<lexical_stats::PrefixLookups>,
    /// Set for a run that asks the shards the filter rules out too: one of them
    /// may have a column that no other shard knows.
    asks_every_shard: bool,
    /// The version checks that go on after their search gave them up.
    late_versions: crate::version_check::LateVersions,
    document_visibility: Option<crate::pb::DocumentVisibility>,
    field_permissions: Option<crate::field_permissions::FieldScope>,
    /// Versions captured before a public query starts, shared with every
    /// delegate. Final disclosure verifies them again; value fetches require
    /// them at the read boundary as well.
    query_read_versions: Option<Arc<Vec<StatsClaim>>>,
    /// Every read of the request names the rows of its pinned versions, or
    /// is refused when they moved: nothing is left to validate at the end.
    reads_at_pin: bool,
    /// Each shard refuses a vector scan of this request unless it stands at
    /// its version in `query_read_versions`.
    scans_under_claims: bool,
    /// What the shards said of their vector backends at those versions, for
    /// a query that asked beside the version reads.
    backends_at_pin: Option<Arc<dense_execution::BackendsAtPin>>,
    /// What the last queries heard of the shards' versions.
    last_looks: Arc<query_progress::LastLooks>,
    vector_read_field: Option<String>,
    /// The embedding model the query vector of that read came from.
    vector_read_model: Option<String>,
    /// Optional distributed vector collection. The product coordinator calls
    /// it once as one provider; it never learns or re-fans its shard topology.
    #[cfg(feature = "net")]
    clustered_vectors: Option<ClusteredTurboVecBackend>,
    /// The name the clustered collection's vectors are read as.
    clustered_vector_field: String,
    /// The product shards' rows the clustered backend was built from.
    #[cfg(feature = "net")]
    clustered_built_from: Arc<crate::pb::BackendRows>,
    /// The embedding the clustered collection's vectors came from. No
    /// shard sees a clustered read, so the coordinator checks the model.
    clustered_embedding: Option<crate::pb::VectorEmbedding>,
    /// Optional measured candidate-depth contract for FP32 reranking.
    dense_quality_profile: Option<Arc<crate::quality::DenseQualityProfile>>,
    /// Synonym table applied to lexical queries unless disabled per request.
    synonyms: Option<Arc<crate::synonyms::SynonymTable>>,
    /// Generation-bound policy consulted by `AUTO` when installed.
    dense_execution_policy: Arc<crate::dense_policy::PolicySlot>,
    /// Product shard-map generation (zero for the implicit static list).
    topology_generation: u64,
    /// Inclusive stable-key ranges parallel to `node_addrs`. Empty for the
    /// legacy explicitly addressed topology.
    hash_ranges: Vec<Option<(u64, u64)>>,
    /// Each shard's first id as the map states it, parallel to `node_addrs`;
    /// empty when nothing states them.
    slot_offsets: Vec<Option<u64>>,
    /// Placement codes parallel to `node_addrs` and their validated tree
    /// (`Empty` and `None` when unplaced).
    placement_codes: Vec<Option<i64>>,
    placement: Option<Arc<crate::placement::Placement>>,
    /// Compiled derived-column declaration from the shard map's `[[derived]]`
    /// table, evaluated during placement routing and consulted by field
    /// permissions. Static for the lifetime of the process.
    derived: Option<Arc<crate::derived::Declaration>>,
    /// Hot topology authority. Public RPC entry points snapshot this once and
    /// recurse into a frozen clone with this field cleared, so no request can
    /// observe half of two generations.
    live_topology: Option<Arc<RwLock<Arc<CoordinatorTopology>>>>,
    /// Watch channel publishing the active live-topology generation so relays
    /// wake when the shard map advances.
    topology_watch: Arc<watch::Sender<u64>>,
    /// Routed writes take a read guard. A cutover holds the owned write guard
    /// while the final WAL tail is verified and the new map is published;
    /// queries do not use this gate.
    write_gate: Arc<tokio::sync::RwLock<()>>,
    cutover_guard: Arc<Mutex<Option<CutoverLease>>>,
    cutover_pending: Arc<std::sync::atomic::AtomicBool>,
    /// Shared by every clone, so any copy's decodes count here.
    membership_id_decodes: builders::IdDecodes,
    /// Product-owned phrase vocabulary for deriving canonical query terms.
    phrase_index: Option<Arc<crate::phrases::PhraseIndex>>,
    /// Request-local observer installed only by public QueryStream. A watch
    /// cell intentionally conflates intermediate snapshots: every revision
    /// is a full replacement, so a slow client only needs the newest one.
    query_progress: Option<Arc<QueryProgressPublisher>>,
    /// Optional memory-mapped stem-to-surface FST lexicon for stemmed `Suggest`.
    surface_lexicon: Option<Arc<crate::turbo_bridge::query_plan::SharedSurfaceLexicon>>,
    /// Optional per-field stem-to-surface FST lexicons overriding `surface_lexicon`.
    field_surface_lexicons:
        Option<Arc<HashMap<String, Arc<crate::turbo_bridge::query_plan::SharedSurfaceLexicon>>>>,
    /// Optional contextual bigram spellchecker for `TermSuggest`.
    spellchecker: Option<Arc<turbo_client::QuerySpellchecker>>,
    /// Optional per-field contextual bigram spellcheckers overriding `spellchecker`.
    field_spellcheckers: Option<Arc<HashMap<String, Arc<turbo_client::QuerySpellchecker>>>>,
    /// Optional reader of the filters in a query's text.
    one_pass_query: Option<Arc<crate::turbo_bridge::query_reader::QueryReader>>,
    /// Tells the moment a query runs at.
    query_clock: Arc<dyn Fn() -> std::time::SystemTime + Send + Sync>,
    /// Optional Stage-2 calibrated `RerankAndHighlight` policy.
    rerank_spec: Option<Arc<crate::turbo_bridge::rerank::RerankSpec>>,
}
