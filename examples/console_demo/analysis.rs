//! The demo's analysis sidecar: the mock, with the text made fit for it.

use std::pin::Pin;
use std::sync::Arc;

use pipestream_search::harness::mock_analysis::MockAnalysis;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};
use turbo_client::proto::result::analysis_service_server::AnalysisService;
use turbo_client::proto::result::{
    analyze_progressive_event, analyze_stream_request, analyze_stream_response, AnalyzeFailure,
    AnalyzePipelineRequest, AnalyzeProgressiveEvent, AnalyzeQueryRequest, AnalyzeQueryResponse,
    AnalyzeStreamRequest, AnalyzeStreamResponse, CapabilitiesRequest, CapabilitiesResponse,
    ChunkLevelsResult, DocumentGraphRequest, DocumentGraphResponse, DocumentWindowRequest,
    DocumentWindowResponse, ExtractionResult, FormatDocumentRequest, FormatDocumentResponse,
    InspectDocumentGraphRequest, ListOutputFormatsRequest, ListOutputFormatsResponse,
    LoadBundleRequest, LoadBundleResponse, LoadConceptSchemeRequest, LoadConceptSchemeResponse,
    MultiResVectorsResult, ProjectChunksRequest, ProjectChunksResponse,
    ProjectSearchDocumentRequest, RecordsResult, ReloadConfigRequest, ReloadConfigResponse,
    RerankAndHighlightRequest, RerankAndHighlightResponse, RerankScoresResult,
    SearchDocumentProjection, SparseTermsResult, TokenVectorsResult, TypedDocumentResult,
    UnloadBundleRequest, UnloadBundleResponse, UnloadConceptSchemeRequest,
    UnloadConceptSchemeResponse,
};

/// The mock analysis sidecar with ASCII punctuation blanked before the mock
/// sees the text (the mock splits on whitespace only, so the prose's
/// "…a seaworthy ship." would otherwise index `ship.` and a query for `ship`
/// would find nothing), paired on the same loopback listener with
/// [`DemoInference`](super::DemoInference) for the console's `/api/embed` Open Inference call.
pub(super) struct DemoAnalysis(pub(super) Arc<MockAnalysis>);

/// `text` with each ASCII punctuation byte as a space: the same length,
/// so every span the mock reports still addresses the original.
fn unpunctuated(text: &str) -> String {
    text.chars()
        .map(|c| if c.is_ascii_punctuation() { ' ' } else { c })
        .collect()
}

fn failure_from_status(status: Status) -> AnalyzeFailure {
    AnalyzeFailure {
        turbo_code: status.code() as i32,
        field: 0,
        message: status.message().to_string(),
    }
}

async fn analyze_one(
    mock: &MockAnalysis,
    source_text: String,
    binding: Option<turbo_client::proto::result::InputBinding>,
) -> Result<DocumentGraphResponse, Status> {
    let mut stream = mock
        .analyze_document_progressive(Request::new(AnalyzePipelineRequest {
            text: unpunctuated(&source_text),
            binding,
            ..Default::default()
        }))
        .await?
        .into_inner();
    while let Some(event) = stream.next().await {
        if let Some(analyze_progressive_event::Event::Complete(mut graph)) = event?.event {
            graph.source_text = source_text;
            return Ok(graph);
        }
    }
    Err(Status::internal(
        "mock progressive analysis ended without Complete",
    ))
}

#[tonic::async_trait]
impl AnalysisService for DemoAnalysis {
    type AnalyzeStreamStream =
        Pin<Box<dyn Stream<Item = Result<AnalyzeStreamResponse, Status>> + Send>>;
    type AnalyzeDocumentProgressiveStream =
        Pin<Box<dyn Stream<Item = Result<AnalyzeProgressiveEvent, Status>> + Send>>;

    async fn capabilities(
        &self,
        request: Request<CapabilitiesRequest>,
    ) -> Result<Response<CapabilitiesResponse>, Status> {
        self.0.capabilities(request).await
    }

    async fn analyze_document_progressive(
        &self,
        mut request: Request<AnalyzePipelineRequest>,
    ) -> Result<Response<Self::AnalyzeDocumentProgressiveStream>, Status> {
        let original = std::mem::take(&mut request.get_mut().text);
        request.get_mut().text = unpunctuated(&original);
        let mut inner = self
            .0
            .analyze_document_progressive(request)
            .await?
            .into_inner();
        let (tx, rx) = mpsc::channel(4);
        tokio::spawn(async move {
            let mut source = Some(original);
            while let Some(item) = inner.next().await {
                let mapped = item.map(|mut ev| {
                    if let Some(analyze_progressive_event::Event::Complete(ref mut g)) = ev.event {
                        if let Some(s) = source.take() {
                            g.source_text = s;
                        }
                    }
                    ev
                });
                if tx.send(mapped).await.is_err() {
                    return;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    /// Each document through the mock's progressive call, answered in order.
    async fn analyze_stream(
        &self,
        request: Request<Streaming<AnalyzeStreamRequest>>,
    ) -> Result<Response<Self::AnalyzeStreamStream>, Status> {
        let mut inbound = request.into_inner();
        let mock = self.0.clone();
        let (tx, rx) = mpsc::channel(16);
        tokio::spawn(async move {
            let mut saw_header = false;
            while let Ok(Some(message)) = inbound.message().await {
                let doc = match message.kind {
                    Some(analyze_stream_request::Kind::Header(_)) => {
                        if saw_header {
                            let _ = tx
                                .send(Err(Status::invalid_argument(
                                    "header may only be the first message of the stream",
                                )))
                                .await;
                            return;
                        }
                        saw_header = true;
                        continue;
                    }
                    Some(analyze_stream_request::Kind::Document(doc)) => {
                        if !saw_header {
                            let _ = tx
                                .send(Err(Status::invalid_argument(
                                    "the first message of the stream must carry a header",
                                )))
                                .await;
                            return;
                        }
                        doc
                    }
                    None => continue,
                };
                let outcome = match String::from_utf8(doc.text)
                    .map_err(|_| Status::invalid_argument("document text is not UTF-8"))
                    .map(|text| (text, doc.binding.clone()))
                {
                    Ok((text, binding)) => match analyze_one(&mock, text, binding).await {
                        Ok(graph) => analyze_stream_response::Outcome::DocumentGraph(graph),
                        Err(status) => {
                            analyze_stream_response::Outcome::Failure(failure_from_status(status))
                        }
                    },
                    Err(status) => {
                        analyze_stream_response::Outcome::Failure(failure_from_status(status))
                    }
                };
                let response = AnalyzeStreamResponse {
                    id: doc.id,
                    outcome: Some(outcome),
                    binding: doc.binding,
                };
                if tx.send(Ok(response)).await.is_err() {
                    return;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn load_bundle(
        &self,
        request: Request<LoadBundleRequest>,
    ) -> Result<Response<LoadBundleResponse>, Status> {
        self.0.load_bundle(request).await
    }

    async fn unload_bundle(
        &self,
        request: Request<UnloadBundleRequest>,
    ) -> Result<Response<UnloadBundleResponse>, Status> {
        self.0.unload_bundle(request).await
    }

    async fn load_concept_scheme(
        &self,
        request: Request<LoadConceptSchemeRequest>,
    ) -> Result<Response<LoadConceptSchemeResponse>, Status> {
        self.0.load_concept_scheme(request).await
    }

    async fn unload_concept_scheme(
        &self,
        request: Request<UnloadConceptSchemeRequest>,
    ) -> Result<Response<UnloadConceptSchemeResponse>, Status> {
        self.0.unload_concept_scheme(request).await
    }

    async fn round_trip_sparse_terms(
        &self,
        req: Request<SparseTermsResult>,
    ) -> Result<Response<SparseTermsResult>, Status> {
        self.0.round_trip_sparse_terms(req).await
    }

    async fn round_trip_token_vectors(
        &self,
        req: Request<TokenVectorsResult>,
    ) -> Result<Response<TokenVectorsResult>, Status> {
        self.0.round_trip_token_vectors(req).await
    }

    async fn round_trip_multi_res_vectors(
        &self,
        req: Request<MultiResVectorsResult>,
    ) -> Result<Response<MultiResVectorsResult>, Status> {
        self.0.round_trip_multi_res_vectors(req).await
    }

    async fn round_trip_rerank_scores(
        &self,
        req: Request<RerankScoresResult>,
    ) -> Result<Response<RerankScoresResult>, Status> {
        self.0.round_trip_rerank_scores(req).await
    }

    async fn round_trip_extraction(
        &self,
        req: Request<ExtractionResult>,
    ) -> Result<Response<ExtractionResult>, Status> {
        self.0.round_trip_extraction(req).await
    }

    async fn round_trip_records(
        &self,
        req: Request<RecordsResult>,
    ) -> Result<Response<RecordsResult>, Status> {
        self.0.round_trip_records(req).await
    }

    async fn round_trip_chunk_levels(
        &self,
        req: Request<ChunkLevelsResult>,
    ) -> Result<Response<ChunkLevelsResult>, Status> {
        self.0.round_trip_chunk_levels(req).await
    }

    async fn round_trip_document_graph(
        &self,
        req: Request<DocumentGraphRequest>,
    ) -> Result<Response<DocumentGraphResponse>, Status> {
        self.0.round_trip_document_graph(req).await
    }

    async fn inspect_document_graph(
        &self,
        req: Request<InspectDocumentGraphRequest>,
    ) -> Result<Response<TypedDocumentResult>, Status> {
        self.0.inspect_document_graph(req).await
    }

    async fn round_trip_typed_document(
        &self,
        req: Request<TypedDocumentResult>,
    ) -> Result<Response<TypedDocumentResult>, Status> {
        self.0.round_trip_typed_document(req).await
    }

    async fn project_search_document(
        &self,
        req: Request<ProjectSearchDocumentRequest>,
    ) -> Result<Response<SearchDocumentProjection>, Status> {
        self.0.project_search_document(req).await
    }

    async fn round_trip_search_projection(
        &self,
        req: Request<SearchDocumentProjection>,
    ) -> Result<Response<SearchDocumentProjection>, Status> {
        self.0.round_trip_search_projection(req).await
    }

    async fn analyze_query(
        &self,
        req: Request<AnalyzeQueryRequest>,
    ) -> Result<Response<AnalyzeQueryResponse>, Status> {
        self.0.analyze_query(req).await
    }

    async fn round_trip_analyze_query(
        &self,
        req: Request<AnalyzeQueryResponse>,
    ) -> Result<Response<AnalyzeQueryResponse>, Status> {
        self.0.round_trip_analyze_query(req).await
    }

    async fn rerank_and_highlight(
        &self,
        req: Request<RerankAndHighlightRequest>,
    ) -> Result<Response<RerankAndHighlightResponse>, Status> {
        self.0.rerank_and_highlight(req).await
    }

    async fn round_trip_rerank_and_highlight(
        &self,
        req: Request<RerankAndHighlightResponse>,
    ) -> Result<Response<RerankAndHighlightResponse>, Status> {
        self.0.round_trip_rerank_and_highlight(req).await
    }

    async fn inspect_document_window(
        &self,
        req: Request<DocumentWindowRequest>,
    ) -> Result<Response<DocumentWindowResponse>, Status> {
        self.0.inspect_document_window(req).await
    }

    async fn project_chunks(
        &self,
        req: Request<ProjectChunksRequest>,
    ) -> Result<Response<ProjectChunksResponse>, Status> {
        self.0.project_chunks(req).await
    }

    async fn list_output_formats(
        &self,
        req: Request<ListOutputFormatsRequest>,
    ) -> Result<Response<ListOutputFormatsResponse>, Status> {
        self.0.list_output_formats(req).await
    }

    async fn format_document(
        &self,
        req: Request<FormatDocumentRequest>,
    ) -> Result<Response<FormatDocumentResponse>, Status> {
        self.0.format_document(req).await
    }

    async fn reload_config(
        &self,
        req: Request<ReloadConfigRequest>,
    ) -> Result<Response<ReloadConfigResponse>, Status> {
        self.0.reload_config(req).await
    }
}
