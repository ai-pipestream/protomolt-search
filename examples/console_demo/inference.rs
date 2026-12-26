//! The demo's embedder behind the Open Inference protocol.

use tonic::{Request, Response, Status};
use turbo_client::proto::grpc_inference_service_server::GrpcInferenceService;
use turbo_client::proto::model_infer_response::InferOutputTensor;
use turbo_client::proto::{
    InferTensorContents, ModelInferRequest, ModelInferResponse, ModelMetadataRequest,
    ModelMetadataResponse, ModelReadyRequest, ModelReadyResponse, ServerLiveRequest,
    ServerLiveResponse, ServerMetadataRequest, ServerMetadataResponse, ServerReadyRequest,
    ServerReadyResponse,
};

use super::*;

/// The Open Inference service of the demo embedder.
pub(super) struct DemoInference;

#[tonic::async_trait]
impl GrpcInferenceService for DemoInference {
    async fn server_live(
        &self,
        _request: Request<ServerLiveRequest>,
    ) -> Result<Response<ServerLiveResponse>, Status> {
        Ok(Response::new(ServerLiveResponse { live: true }))
    }

    async fn server_ready(
        &self,
        _request: Request<ServerReadyRequest>,
    ) -> Result<Response<ServerReadyResponse>, Status> {
        Ok(Response::new(ServerReadyResponse { ready: true }))
    }

    async fn model_ready(
        &self,
        _request: Request<ModelReadyRequest>,
    ) -> Result<Response<ModelReadyResponse>, Status> {
        Ok(Response::new(ModelReadyResponse { ready: true }))
    }

    async fn server_metadata(
        &self,
        _request: Request<ServerMetadataRequest>,
    ) -> Result<Response<ServerMetadataResponse>, Status> {
        Err(Status::unimplemented("demo inference server"))
    }

    /// The model the demo embedder runs, as a turbo-kserve endpoint reports
    /// it: the console names it on every dense query it builds.
    async fn model_metadata(
        &self,
        request: Request<ModelMetadataRequest>,
    ) -> Result<Response<ModelMetadataResponse>, Status> {
        let properties = HashMap::from([
            ("model_info.model_id".to_string(), DEMO_MODEL.to_string()),
            ("model_info.dim".to_string(), DIM.to_string()),
            ("model_info.task".to_string(), "embed".to_string()),
        ]);
        Ok(Response::new(ModelMetadataResponse {
            name: request.into_inner().name,
            properties,
            ..Default::default()
        }))
    }

    async fn model_infer(
        &self,
        request: Request<ModelInferRequest>,
    ) -> Result<Response<ModelInferResponse>, Status> {
        let inner = request.into_inner();
        let input = inner
            .inputs
            .first()
            .ok_or_else(|| Status::invalid_argument("missing texts input tensor"))?;
        let raw_texts = input
            .contents
            .as_ref()
            .map(|c| c.bytes_contents.as_slice())
            .unwrap_or(&[]);
        if raw_texts.is_empty() {
            return Err(Status::invalid_argument("empty texts input tensor"));
        }
        let mut fp32_contents = Vec::with_capacity(raw_texts.len() * DIM);
        for raw in raw_texts {
            let text = std::str::from_utf8(raw)
                .map_err(|_| Status::invalid_argument("input text is not UTF-8"))?;
            fp32_contents.extend(embed(text));
        }
        Ok(Response::new(ModelInferResponse {
            model_name: inner.model_name,
            model_version: inner.model_version,
            id: inner.id,
            parameters: HashMap::new(),
            outputs: vec![InferOutputTensor {
                name: "embeddings".into(),
                datatype: "FP32".into(),
                shape: vec![raw_texts.len() as i64, DIM as i64],
                parameters: HashMap::new(),
                contents: Some(InferTensorContents {
                    fp32_contents,
                    ..Default::default()
                }),
            }],
            raw_output_contents: Vec::new(),
        }))
    }
}
