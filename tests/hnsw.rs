//! The HNSW graph provider served by real nodes behind a
//! coordinator: it is selected by `vector_backend`, EXHAUSTIVE and AUTO pin
//! enumeration of every admitted row and match the FP32 oracle, BALANCED
//! finds the FP32 top-k through a graph each node builds on seal/flush
//! (while unsealed tails enumerate) and reports exact FP32 scores without
//! certifying coverage, and the streaming scan reaches it with the
//! request's candidate depth.

mod common;

use common::{start_node, unit_vectors};
use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::hnsw::{BuildMode, HnswConfig, HNSW};
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    filter_query, search_query, selection_query, stream_search_request, stream_search_response,
    AddDocumentsRequest, AddVectorsRequest, BooleanQuery, CompositeSearchStrategy, DenseCoverage,
    DenseExecutionMode, DenseFilterRegimes, DenseFilterStrategy, DenseQuery, DenseScorePrecision,
    DenseTechnique, DenseTermination, FacetValue, FilterQuery, FlushRequest,
    GetVectorBackendRequest, QueryRequest, QueryResponse, SearchQuery, SelectionOperator,
    SelectionQuery, StartStreamSearch, StreamSearchRequest, VectorQualityContract,
};
use pipestream_search::vector::VectorIndex;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Request;

#[path = "hnsw/both_copies_break.rs"]
mod both_copies_break;
#[path = "hnsw/default_floor_mode.rs"]
mod default_floor_mode;
#[path = "hnsw/fixtures.rs"]
mod fixtures;
pub(crate) use fixtures::*;
#[path = "hnsw/ann_and_qualification.rs"]
mod ann_and_qualification;
#[path = "hnsw/bounded_shared.rs"]
mod bounded_shared;
#[path = "hnsw/bounded_shared_changes.rs"]
mod bounded_shared_changes;
#[path = "hnsw/filtered_and_policy.rs"]
mod filtered_and_policy;
#[path = "hnsw/hedge_floor_cost.rs"]
mod hedge_floor_cost;
#[path = "hnsw/hybrid_pruning.rs"]
mod hybrid_pruning;
#[path = "hnsw/multi_shard_floor_pruning.rs"]
mod multi_shard_floor_pruning;
#[path = "hnsw/opportunistic_cost.rs"]
mod opportunistic_cost;
#[path = "hnsw/pages.rs"]
mod pages;
#[path = "hnsw/pages_in_hand.rs"]
mod pages_in_hand;
#[path = "hnsw/paused_shard_stands.rs"]
mod paused_shard_stands;
#[path = "hnsw/primary_down.rs"]
mod primary_down;
#[path = "hnsw/profile_data.rs"]
mod profile_data;
#[path = "hnsw/seed_left_out.rs"]
mod seed_left_out;
#[path = "hnsw/seeded_cap.rs"]
mod seeded_cap;
#[path = "hnsw/seeded_cap_cost.rs"]
mod seeded_cap_cost;
#[path = "hnsw/seeded_changes.rs"]
mod seeded_changes;
#[path = "hnsw/seeded_depth.rs"]
mod seeded_depth;
#[path = "hnsw/seeded_failover.rs"]
mod seeded_failover;
#[path = "hnsw/seeded_pass.rs"]
mod seeded_pass;
#[path = "hnsw/seeded_update_cost.rs"]
mod seeded_update_cost;
#[path = "hnsw/shard_beam_full.rs"]
mod shard_beam_full;
#[path = "hnsw/stream_answers_out.rs"]
mod stream_answers_out;
#[path = "hnsw/stream_certificates_and_identities.rs"]
mod stream_certificates_and_identities;
#[path = "hnsw/stream_fleet_oracle.rs"]
mod stream_fleet_oracle;
#[path = "hnsw/stream_graph.rs"]
mod stream_graph;
#[path = "hnsw/stream_profile.rs"]
mod stream_profile;
#[path = "hnsw/stream_rows_out.rs"]
mod stream_rows_out;
#[path = "hnsw/stream_share.rs"]
mod stream_share;
#[path = "hnsw/stream_single.rs"]
mod stream_single;
#[path = "hnsw/stream_top_rows.rs"]
mod stream_top_rows;
#[path = "hnsw/stream_walk_cost.rs"]
mod stream_walk_cost;
#[path = "hnsw/stream_walks.rs"]
mod stream_walks;
#[path = "hnsw/stuck_behind_relays.rs"]
mod stuck_behind_relays;
#[path = "hnsw/tail_and_patience.rs"]
mod tail_and_patience;
#[path = "hnsw/walks_remembered.rs"]
mod walks_remembered;
#[path = "hnsw/widen_replicas.rs"]
mod widen_replicas;
#[path = "hnsw/widen_together.rs"]
mod widen_together;
