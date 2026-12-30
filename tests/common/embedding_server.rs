//! A server that makes vectors and says which model it does it with.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};
use turbo_client::proto::{
    self as wire,
    grpc_inference_service_server::{GrpcInferenceService, GrpcInferenceServiceServer},
};

/// A model as `turbo-kserve` states it. Every text gets the unit vector along `axis`.
#[derive(Clone, Debug)]
pub struct Model {
    pub id: String,
    pub revision: &'static str,
    /// The digest of its files, of this one digit.
    pub digit: &'static str,
    pub axis: usize,
}

#[derive(Clone)]
pub struct EmbeddingServer {
    pub model: Arc<Mutex<Model>>,
    /// The width it states, and the one its vectors have.
    pub reported: usize,
    pub returned: usize,
    /// How often it was asked for its model.
    pub asked: Arc<AtomicUsize>,
    /// The calls for vectors that came, and whether they are answered.
    pub called: Arc<AtomicUsize>,
    pub silent: Arc<AtomicBool>,
}

impl EmbeddingServer {
    pub fn new(id: &str, dim: usize) -> Self {
        let model = Model {
            id: id.to_owned(),
            revision: "1",
            digit: "a",
            axis: 0,
        };
        Self {
            model: Arc::new(Mutex::new(model)),
            reported: dim,
            returned: dim,
            asked: Arc::default(),
            called: Arc::default(),
            silent: Arc::default(),
        }
    }

    pub async fn serve(self, listener: TcpListener) -> Result<(), tonic::transport::Error> {
        self.serve_until(listener, std::future::pending()).await
    }

    /// Serves until `end`, and then ends in good order.
    pub async fn serve_until(
        self,
        listener: TcpListener,
        end: impl std::future::Future<Output = ()>,
    ) -> Result<(), tonic::transport::Error> {
        Server::builder()
            .add_service(GrpcInferenceServiceServer::new(self))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), end)
            .await
    }

    fn model(&self) -> Model {
        self.model.lock().unwrap().clone()
    }
}

#[tonic::async_trait]
impl GrpcInferenceService for EmbeddingServer {
    async fn server_live(
        &self,
        _: Request<wire::ServerLiveRequest>,
    ) -> Result<Response<wire::ServerLiveResponse>, Status> {
        Ok(Response::new(wire::ServerLiveResponse { live: true }))
    }
    async fn server_ready(
        &self,
        _: Request<wire::ServerReadyRequest>,
    ) -> Result<Response<wire::ServerReadyResponse>, Status> {
        Ok(Response::new(wire::ServerReadyResponse { ready: true }))
    }
    async fn model_ready(
        &self,
        _: Request<wire::ModelReadyRequest>,
    ) -> Result<Response<wire::ModelReadyResponse>, Status> {
        Ok(Response::new(wire::ModelReadyResponse { ready: true }))
    }
    async fn server_metadata(
        &self,
        _: Request<wire::ServerMetadataRequest>,
    ) -> Result<Response<wire::ServerMetadataResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn model_metadata(
        &self,
        _: Request<wire::ModelMetadataRequest>,
    ) -> Result<Response<wire::ModelMetadataResponse>, Status> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        let model = self.model();
        let properties = [
            ("model_id", model.id),
            ("revision", model.revision.into()),
            ("manifest_sha256", model.digit.repeat(64)),
            ("task", "embed".into()),
            ("dim", self.reported.to_string()),
            ("pooling", "mean".into()),
            ("normalize", "l2".into()),
        ]
        .map(|(key, value)| (format!("model_info.{key}"), value));
        Ok(Response::new(wire::ModelMetadataResponse {
            properties: properties.into_iter().collect(),
            ..Default::default()
        }))
    }
    async fn model_infer(
        &self,
        request: Request<wire::ModelInferRequest>,
    ) -> Result<Response<wire::ModelInferResponse>, Status> {
        self.called.fetch_add(1, Ordering::SeqCst);
        if self.silent.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        let model = self.model();
        let mut vector = vec![0.0f32; self.returned];
        vector[model.axis] = 1.0;
        Ok(Response::new(wire::ModelInferResponse {
            model_name: request.into_inner().model_name,
            model_version: model.revision.into(),
            outputs: vec![wire::model_infer_response::InferOutputTensor {
                name: "vectors".into(),
                datatype: "FP32".into(),
                shape: vec![1, self.returned as i64],
                contents: Some(wire::InferTensorContents {
                    fp32_contents: vector,
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        }))
    }
}
