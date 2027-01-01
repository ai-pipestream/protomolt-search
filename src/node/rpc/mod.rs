//! [`NodeService`] gRPC trait implementation delegating to domain handlers.

mod admin_ingest;
mod backend_rows;
mod boolean_agg;
mod browse_values;
mod lexical;
mod vector_search;

#[cfg(feature = "net")]
pub(crate) use admin_ingest::StagedImage;
pub(crate) use vector_search::{check_kept, check_widen_offer, collapse_conflict, BarSlot};
pub(in crate::node) use vector_search::{PausedWalks, WalkBytes};

use crate::node::*;
use crate::rows_coming_back::beside;
use crate::write_outcome::nothing_stored;
use tokio_stream::Stream;

/// The request leg of one bidirectional stream; in service it is tonic's
/// decoder, and a test can hand a handler any stream of the same frames.
trait RequestLeg<M>: Stream<Item = Result<M, Status>> + Unpin {}

impl<M, S: Stream<Item = Result<M, Status>> + Unpin> RequestLeg<M> for S {}

impl NodeServiceImpl {
    /// The shard this node is.
    pub(crate) fn shard_identity(&self) -> crate::pb::ShardIdentity {
        crate::pb::ShardIdentity {
            collection: self.config.collection.clone(),
            slot_offset: self.config.slot_offset,
        }
    }

    /// `request`, unless it names another shard. Every call passes here
    /// before its handler, so a call meant for another shard reads and
    /// stores nothing.
    fn meant_here<T>(&self, request: Request<T>) -> Result<Request<T>, Status> {
        crate::shard_name::check(request.metadata(), &self.shard_identity())?;
        Ok(request)
    }
}

/// A call that changes the shard first waits until the rows are back that the
/// last stop kept in the log. A call that selects or counts rows is served
/// without them, and says so beside its answer.
#[tonic::async_trait]
impl NodeService for NodeServiceImpl {
    type SearchShardStream =
        crate::metrics::Timed<ReceiverStream<Result<SearchShardResponse, Status>>>;
    type StreamSearchStream = crate::metrics::Timed<BacklogRx<StreamSearchResponse>>;
    type Bm25QueryStreamStream = crate::metrics::Timed<BacklogRx<Bm25QueryStreamResponse>>;
    type ReadWalStream = crate::metrics::Timed<ReceiverStream<Result<ReadWalResponse, Status>>>;
    type StreamSnapshotStream =
        crate::metrics::Timed<ReceiverStream<Result<SnapshotChunk, Status>>>;

    async fn search_shard(
        &self,
        request: Request<Streaming<SearchShardRequest>>,
    ) -> Result<Response<Self::SearchShardStream>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_search_shard(self.meant_here(request)?),
        )
        .await
    }

    /// Filter-only browse: admitted ids above the floor, ascending, at
    /// most k, or ordered by a column under `sort`. Match-all over the DOCUMENT space (bm25 postings), gated
    /// by the same resolved filter every scored route admits through;
    /// no scoring, no heap — the order is the id order.
    async fn browse_shard(
        &self,
        request: Request<crate::pb::BrowseShardRequest>,
    ) -> Result<Response<crate::pb::BrowseShardResponse>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_browse_shard(self.meant_here(request)?),
        )
        .await
    }

    async fn resolve_filter_bitmap(
        &self,
        request: Request<crate::pb::FilterBitmapRequest>,
    ) -> Result<Response<crate::pb::FilterBitmapResponse>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_resolve_filter_bitmap(self.meant_here(request)?),
        )
        .await
    }

    async fn check_backend_rows(
        &self,
        request: Request<crate::pb::CheckBackendRowsRequest>,
    ) -> Result<Response<crate::pb::CheckBackendRowsResponse>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_check_backend_rows(self.meant_here(request)?),
        )
        .await
    }

    async fn resolve_lexical_bitmap(
        &self,
        request: Request<LexicalBitmapRequest>,
    ) -> Result<Response<MembershipBitmapResponse>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_resolve_lexical_bitmap(self.meant_here(request)?),
        )
        .await
    }

    async fn resolve_vector_bitmap(
        &self,
        request: Request<VectorBitmapRequest>,
    ) -> Result<Response<MembershipBitmapResponse>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_resolve_vector_bitmap(self.meant_here(request)?),
        )
        .await
    }

    async fn evaluate_boolean(
        &self,
        request: Request<crate::pb::BooleanShardRequest>,
    ) -> Result<Response<crate::pb::BooleanShardResponse>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_evaluate_boolean(self.meant_here(request)?),
        )
        .await
    }

    async fn aggregate_shard(
        &self,
        request: Request<crate::pb::AggregateShardRequest>,
    ) -> Result<Response<crate::pb::AggregateShardResponse>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_aggregate_shard(self.meant_here(request)?),
        )
        .await
    }

    async fn quantile_counts(
        &self,
        request: Request<crate::pb::QuantileCountsRequest>,
    ) -> Result<Response<crate::pb::QuantileCountsResponse>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_quantile_counts(self.meant_here(request)?),
        )
        .await
    }

    async fn read_wal(
        &self,
        request: Request<ReadWalRequest>,
    ) -> Result<Response<Self::ReadWalStream>, Status> {
        self.handle_read_wal(self.meant_here(request)?).await
    }

    async fn apply_wal_binding(
        &self,
        request: Request<crate::pb::ApplyWalBindingRequest>,
    ) -> Result<Response<crate::pb::ApplyWalBindingResponse>, Status> {
        self.rows_restored().await?;
        let request = self.meant_here(request)?;
        let brings = self.brought_by(&request, Brings::Other);
        self.plane_hears_of_writes(brings).await?;
        self.handle_apply_wal_binding(request).await
    }

    async fn compact_shard(
        &self,
        request: Request<crate::pb::CompactShardRequest>,
    ) -> Result<Response<crate::pb::CompactShardResponse>, Status> {
        self.rows_restored().await?;
        self.handle_compact_shard(self.meant_here(request)?).await
    }

    async fn health(
        &self,
        request: Request<HealthRequest>,
    ) -> Result<Response<HealthResponse>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_health(self.meant_here(request)?),
        )
        .await
    }

    async fn stream_search(
        &self,
        request: Request<Streaming<StreamSearchRequest>>,
    ) -> Result<Response<Self::StreamSearchStream>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_stream_search(self.meant_here(request)?),
        )
        .await
    }

    async fn get_vector_backend(
        &self,
        request: Request<GetVectorBackendRequest>,
    ) -> Result<Response<GetVectorBackendResponse>, Status> {
        self.handle_get_vector_backend(self.meant_here(request)?)
            .await
    }

    async fn configure_vector_backend(
        &self,
        request: Request<ConfigureVectorBackendRequest>,
    ) -> Result<Response<ConfigureVectorBackendResponse>, Status> {
        self.rows_restored().await?;
        self.plane_hears_of_writes(Brings::Other).await?;
        self.handle_configure_vector_backend(self.meant_here(request)?)
            .await
    }

    async fn add_vectors(
        &self,
        request: Request<Streaming<AddVectorsRequest>>,
    ) -> Result<Response<AddVectorsResponse>, Status> {
        let request = self.meant_here(request)?;
        self.rows_restored().await?;
        let brings = self.brought_by(&request, Brings::Part(RowPart::Vector));
        self.plane_hears_of_writes(brings).await?;
        let node = self.for_call(request.metadata(), brings).await?;
        crate::metrics::timed(Route::AddVectors, request, |request| {
            node.unless_fenced(node.handle_add_vectors(crate::metrics::nested(request)))
        })
        .await
    }

    async fn flush(
        &self,
        request: Request<FlushRequest>,
    ) -> Result<Response<FlushResponse>, Status> {
        self.rows_restored().await?;
        self.handle_flush(self.meant_here(request)?).await
    }

    async fn install_snapshot(
        &self,
        request: Request<Streaming<SnapshotChunk>>,
    ) -> Result<Response<InstallSnapshotResponse>, Status> {
        self.handle_install_snapshot(self.meant_here(request)?)
            .await
    }

    async fn export_snapshot(
        &self,
        request: Request<ExportSnapshotRequest>,
    ) -> Result<Response<ExportSnapshotResponse>, Status> {
        self.handle_export_snapshot(self.meant_here(request)?).await
    }

    async fn stream_snapshot(
        &self,
        request: Request<StreamSnapshotRequest>,
    ) -> Result<Response<Self::StreamSnapshotStream>, Status> {
        self.handle_stream_snapshot(self.meant_here(request)?).await
    }

    async fn install_snapshot_from(
        &self,
        request: Request<InstallSnapshotFromRequest>,
    ) -> Result<Response<InstallSnapshotResponse>, Status> {
        self.rows_restored().await?;
        self.handle_install_snapshot_from(self.meant_here(request)?)
            .await
    }

    async fn add_documents(
        &self,
        request: Request<Streaming<AddDocumentsRequest>>,
    ) -> Result<Response<AddDocumentsResponse>, Status> {
        let request = self.meant_here(request)?;
        self.rows_restored().await?;
        let brings = self.brought_by(&request, Brings::Part(RowPart::Document));
        self.plane_hears_of_writes(brings).await?;
        let node = self.for_call(request.metadata(), brings).await?;
        crate::metrics::timed(Route::AddDocuments, request, |request| {
            node.unless_fenced(node.handle_add_documents(crate::metrics::nested(request)))
        })
        .await
    }

    async fn delete_documents(
        &self,
        request: Request<DeleteDocumentsRequest>,
    ) -> Result<Response<DeleteDocumentsResponse>, Status> {
        self.rows_restored().await?;
        let request = self.meant_here(request)?;
        let brings = self.brought_by(&request, Brings::Other);
        self.plane_hears_of_writes(brings).await?;
        self.handle_delete_documents(request).await
    }

    async fn commit_replacements(
        &self,
        request: Request<CommitReplacementsRequest>,
    ) -> Result<Response<CommitReplacementsResponse>, Status> {
        self.rows_restored().await?;
        let request = self.meant_here(request)?;
        let brings = self.brought_by(&request, Brings::Other);
        self.plane_hears_of_writes(brings).await?;
        self.handle_commit_replacements(request).await
    }

    async fn ingest_mapped(
        &self,
        request: Request<Streaming<IngestMappedRequest>>,
    ) -> Result<Response<IngestMappedResponse>, Status> {
        let request = self.meant_here(request)?;
        self.rows_restored().await.map_err(nothing_stored)?;
        let brings = self.brought_by(&request, self.stream_brings);
        self.plane_hears_of_writes(brings).await?;
        let node = self
            .for_call(request.metadata(), self.stream_brings)
            .await
            .map_err(nothing_stored)?;
        crate::metrics::timed(Route::IngestMapped, request, |request| {
            node.unless_fenced(node.handle_ingest_mapped(crate::metrics::nested(request)))
        })
        .await
    }

    async fn term_stats(
        &self,
        request: Request<TermStatsRequest>,
    ) -> Result<Response<TermStatsResponse>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_term_stats(self.meant_here(request)?),
        )
        .await
    }

    async fn expand_term_prefix(
        &self,
        request: Request<crate::pb::ExpandTermPrefixRequest>,
    ) -> Result<Response<crate::pb::ExpandTermPrefixResponse>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_expand_term_prefix(self.meant_here(request)?),
        )
        .await
    }

    async fn suggest_terms(
        &self,
        request: Request<crate::pb::SuggestTermsRequest>,
    ) -> Result<Response<crate::pb::SuggestTermsResponse>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_suggest_terms(self.meant_here(request)?),
        )
        .await
    }

    async fn bm25_query(
        &self,
        request: Request<Bm25QueryRequest>,
    ) -> Result<Response<Bm25QueryResponse>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_bm25_query(self.meant_here(request)?),
        )
        .await
    }

    async fn bm25_phrase_query(
        &self,
        request: Request<crate::pb::Bm25PhraseQueryRequest>,
    ) -> Result<Response<Bm25QueryResponse>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_bm25_phrase_query(self.meant_here(request)?),
        )
        .await
    }

    async fn bm25_query_stream(
        &self,
        request: Request<Streaming<Bm25QueryStreamRequest>>,
    ) -> Result<Response<Self::Bm25QueryStreamStream>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_bm25_query_stream(self.meant_here(request)?),
        )
        .await
    }

    async fn bm25_rescore(
        &self,
        request: Request<Bm25RescoreRequest>,
    ) -> Result<Response<Bm25RescoreResponse>, Status> {
        self.handle_bm25_rescore(self.meant_here(request)?).await
    }

    async fn fetch_values(
        &self,
        request: Request<crate::pb::FetchValuesRequest>,
    ) -> Result<Response<crate::pb::FetchValuesResponse>, Status> {
        self.handle_fetch_values(self.meant_here(request)?).await
    }

    async fn vector_rescore(
        &self,
        request: Request<VectorRescoreRequest>,
    ) -> Result<Response<VectorRescoreResponse>, Status> {
        self.handle_vector_rescore(self.meant_here(request)?).await
    }

    async fn exact_vector_rescore(
        &self,
        request: Request<ExactVectorRescoreRequest>,
    ) -> Result<Response<ExactVectorRescoreResponse>, Status> {
        self.handle_exact_vector_rescore(self.meant_here(request)?)
            .await
    }

    async fn get_documents(
        &self,
        request: Request<GetDocumentsRequest>,
    ) -> Result<Response<GetDocumentsResponse>, Status> {
        self.handle_get_documents(self.meant_here(request)?).await
    }

    async fn resolve_parents(
        &self,
        request: Request<ResolveParentsRequest>,
    ) -> Result<Response<ResolveParentsResponse>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_resolve_parents(self.meant_here(request)?),
        )
        .await
    }

    async fn expand_parents(
        &self,
        request: Request<crate::pb::ExpandParentsRequest>,
    ) -> Result<Response<crate::pb::ExpandParentsResponse>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_expand_parents(self.meant_here(request)?),
        )
        .await
    }

    async fn hybrid_shard(
        &self,
        request: Request<HybridShardRequest>,
    ) -> Result<Response<HybridShardResponse>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_hybrid_shard(self.meant_here(request)?),
        )
        .await
    }

    async fn shard_legs(
        &self,
        request: Request<ShardLegsRequest>,
    ) -> Result<Response<ShardLegsResponse>, Status> {
        beside(
            self.rows_coming_back(),
            self.handle_shard_legs(self.meant_here(request)?),
        )
        .await
    }

    async fn score_splade(
        &self,
        request: Request<crate::pb::ScoreSpladeRequest>,
    ) -> Result<Response<crate::pb::ScoreSpladeResponse>, Status> {
        self.handle_score_splade(self.meant_here(request)?).await
    }

    async fn rescore_matryoshka(
        &self,
        request: Request<crate::pb::RescoreMatryoshkaRequest>,
    ) -> Result<Response<crate::pb::RescoreMatryoshkaResponse>, Status> {
        self.handle_rescore_matryoshka(self.meant_here(request)?)
            .await
    }
}
