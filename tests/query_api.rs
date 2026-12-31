//! Public `Query` adapter acceptance (`src/query.rs`): every supported shape executes bitwise-identically
//! to the ordinary route it maps onto, provenance names the signals,
//! and every unsupported construct is refused by name.

mod common;

use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    aggregate_result, query_stream_response, search_query, selection_query,
    selection_score_strategy, AddDocumentsRequest, AddVectorsRequest, AggregateOp,
    AggregateRequest, Aggregation, Bm25SearchRequest, BooleanQuery, BoostQuery, BoostRescore,
    CascadeScore, CollapseSpec, CompositeScorer, CompositeSearchStrategy, DecomposedScore,
    DeleteDocumentsRequest, DenseCoverage, DenseExecutionMode, DenseExecutionOutcome,
    DensePrecisionRequest, DenseQualityPolicy, DenseQuery, DocLineage, FacetValue, FilterQuery,
    FlushRequest, FusionMode, HealthRequest, HybridLegOptions, HybridSearchRequest, IntegerValue,
    LexicalQuery, QueryRequest, QueryResponse, QuerySort, QueryStreamCompletion, QueryStreamPhase,
    QueryStreamRequest, QueryStreamResponse, QueryStreamRevision, RrfScore, ScoreOp, ScoreStage,
    SearchQuery, SearchRequest, SelectionOperator, SelectionQuery, SelectionScoreStrategy,
    VectorQualityContract,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::StreamExt;
use tonic::Request;

use common::faulty_node::Faults;
use common::{fit_calibration, mock::start_mock_analysis, start_empty_node, unit_vectors};

#[path = "common/cluster.rs"]
mod cluster;
#[path = "common/dir.rs"]
mod dir;
use cluster::{load_linked_shard, start_shard, ShardGuard, ShardSpec};

#[path = "query_api/copied_relays.rs"]
mod copied_relays;
#[path = "query_api/fixtures.rs"]
mod fixtures;
pub(crate) use fixtures::*;
#[path = "query_api/behind_relays.rs"]
mod behind_relays;
#[path = "query_api/boolean_selection.rs"]
mod boolean_selection;
#[path = "query_api/clustered_ahead.rs"]
mod clustered_ahead;
#[path = "query_api/clustered_deletes.rs"]
mod clustered_deletes;
#[path = "query_api/clustered_generation.rs"]
mod clustered_generation;
#[path = "query_api/clustered_leg_ties.rs"]
mod clustered_leg_ties;
#[path = "query_api/clustered_loss.rs"]
mod clustered_loss;
#[path = "query_api/clustered_over_a_relay.rs"]
mod clustered_over_a_relay;
#[path = "query_api/clustered_routes.rs"]
mod clustered_routes;
#[path = "query_api/clustered_second_run.rs"]
mod clustered_second_run;
#[path = "query_api/clustered_shard_reads.rs"]
mod clustered_shard_reads;
#[path = "query_api/clustered_unconfirmed.rs"]
mod clustered_unconfirmed;
#[path = "query_api/clustered_unserved.rs"]
mod clustered_unserved;
#[path = "query_api/collapse.rs"]
mod collapse;
#[path = "query_api/collapse_shard_loss.rs"]
mod collapse_shard_loss;
#[path = "query_api/composites_and_validation.rs"]
mod composites_and_validation;
#[path = "query_api/count_time_limits.rs"]
mod count_time_limits;
#[path = "query_api/cursors_and_browse.rs"]
mod cursors_and_browse;
#[path = "query_api/default_route.rs"]
mod default_route;
#[path = "query_api/document_expansion_loss.rs"]
mod document_expansion_loss;
#[path = "query_api/document_identities.rs"]
mod document_identities;
#[path = "query_api/filter_limits.rs"]
mod filter_limits;
#[path = "query_api/health_marks.rs"]
mod health_marks;
#[path = "query_api/hedged_replica.rs"]
mod hedged_replica;
#[path = "query_api/hybrid_stream_loss.rs"]
mod hybrid_stream_loss;
#[path = "query_api/identity_exchange_loss.rs"]
mod identity_exchange_loss;
#[path = "query_api/keywords_without_a_child.rs"]
mod keywords_without_a_child;
#[path = "query_api/late_loss.rs"]
mod late_loss;
#[path = "query_api/leaves_and_dense_modes.rs"]
mod leaves_and_dense_modes;
#[path = "query_api/listing_loss.rs"]
mod listing_loss;
#[path = "query_api/multi_key_sorting.rs"]
mod multi_key_sorting;
#[path = "query_api/older_relays.rs"]
mod older_relays;
#[path = "query_api/query_streaming.rs"]
mod query_streaming;
#[path = "query_api/replica_failover.rs"]
mod replica_failover;
#[path = "query_api/round_trips.rs"]
mod round_trips;
#[path = "query_api/rows_coming_back.rs"]
mod rows_coming_back;
#[path = "query_api/scan_beside_read.rs"]
mod scan_beside_read;
#[path = "query_api/search_ahead.rs"]
mod search_ahead;
#[path = "query_api/shard_faults.rs"]
mod shard_faults;
#[path = "query_api/shard_loss.rs"]
mod shard_loss;
#[path = "query_api/should_bounds.rs"]
mod should_bounds;
#[path = "query_api/stack_depth.rs"]
mod stack_depth;
#[path = "query_api/streamed_failover.rs"]
mod streamed_failover;
#[path = "query_api/streamed_hedge.rs"]
mod streamed_hedge;
#[path = "query_api/sums_without_a_shard.rs"]
mod sums_without_a_shard;
