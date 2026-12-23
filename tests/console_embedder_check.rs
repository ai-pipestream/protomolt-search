//! The console's embedder against a provider and a cluster
//! (`src/console/embedder_check.rs`, `src/analyzer/embed.rs`): a KServe
//! provider reports the model it runs and its width, `PreviewEmbedding`
//! returns that model with the vector, a vector of another width than the
//! one reported is refused, and `Console::check_embedder` refuses an
//! embedder whose model or width is not what every shard's vector field
//! holds, naming both.

use std::net::SocketAddr;

use pipestream_search::console::{Console, ConsoleConfig};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::{start_empty_node, stated_embedding};
use pipestream_search::node::NodeConfig;
use pipestream_search::security::ToolClient;
use pipestream_search::MAX_MESSAGE_BYTES;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tonic::transport::Server;
use tonic::{Request, Response, Status};
use turbo_client::proto::{
    self as wire,
    grpc_inference_service_server::{GrpcInferenceService, GrpcInferenceServiceServer},
};

const MODEL: &str = "minilm-test";
const DIM: usize = 8;

/// A KServe embedding endpoint that reports `model` at `reported` dimensions
/// and answers every text with a unit vector `returned` wide.
#[derive(Clone)]
struct Provider {
    model: String,
    reported: usize,
    returned: usize,
}

#[tonic::async_trait]
impl GrpcInferenceService for Provider {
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
        let properties = [
            ("model_info.model_id", self.model.clone()),
            ("model_info.revision", "1".into()),
            ("model_info.manifest_sha256", "a".repeat(64)),
            ("model_info.task", "embed".into()),
            ("model_info.dim", self.reported.to_string()),
            ("model_info.pooling", "mean".into()),
            ("model_info.normalize", "l2".into()),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect();
        Ok(Response::new(wire::ModelMetadataResponse {
            properties,
            ..Default::default()
        }))
    }
    async fn model_infer(
        &self,
        _: Request<wire::ModelInferRequest>,
    ) -> Result<Response<wire::ModelInferResponse>, Status> {
        let mut vector = vec![0.0f32; self.returned];
        vector[0] = 1.0;
        Ok(Response::new(wire::ModelInferResponse {
            outputs: vec![wire::model_infer_response::InferOutputTensor {
                name: "embeddings".into(),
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

async fn provider(model: &str, reported: usize, returned: usize) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}?model={model}", listener.local_addr().unwrap());
    let service = Provider {
        model: model.to_string(),
        reported,
        returned,
    };
    tokio::spawn(
        Server::builder()
            .add_service(GrpcInferenceServiceServer::new(service))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    addr
}

/// A coordinator over nodes each built from one config, served over gRPC.
async fn coordinator(configs: Vec<NodeConfig>) -> String {
    let mut nodes = Vec::new();
    for config in configs {
        let (addr, _handle) = start_empty_node(config).await;
        nodes.push(addr);
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let service = CoordinatorServiceImpl::new(nodes);
    tokio::spawn(
        Server::builder()
            .add_service(CoordinatorServiceImpl::into_server(
                service,
                MAX_MESSAGE_BYTES,
            ))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    addr
}

async fn console(coordinator: &str, analysis: Option<String>) -> Console {
    Console::bind(ConsoleConfig {
        listen: "127.0.0.1:0".into(),
        coordinator: coordinator.to_string(),
        nodes: Vec::new(),
        analysis,
        security: ToolClient::from_args(Vec::<String>::new()).unwrap(),
        allow_remote: false,
    })
    .await
    .unwrap()
}

/// `PreviewEmbedding` through the BFF: the HTTP status and the JSON body.
async fn preview(addr: SocketAddr, text: &str) -> (u16, Value) {
    let body = serde_json::json!({ "text": text }).to_string();
    let request = format!(
        "POST /bff/v1/ai.protomolt.console.bff.v1.ConsoleBffService/PreviewEmbedding HTTP/1.1\r\n\
         Host: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    );
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").expect("a header terminator");
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .expect("a status line");
    (status, serde_json::from_str(body).expect("a JSON body"))
}

async fn serve(console: Console) -> SocketAddr {
    let addr = console.local_addr();
    tokio::spawn(async move {
        let _ = console.serve().await;
    });
    addr
}

#[tokio::test]
async fn an_embedder_holding_the_clusters_model_passes_and_reports_it() {
    let cluster = coordinator(vec![
        stated_embedding(MODEL, DIM),
        stated_embedding(MODEL, DIM),
    ])
    .await;
    let console = console(&cluster, Some(provider(MODEL, DIM, DIM).await)).await;
    let identity = console
        .check_embedder()
        .await
        .unwrap()
        .expect("an embedder is configured");
    assert_eq!(
        (identity.model.as_str(), identity.dims),
        (MODEL, DIM as u32)
    );

    let (status, body) = preview(serve(console).await, "court opinion").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["model"], MODEL);
    assert_eq!(body["dim"], DIM);
    assert_eq!(body["vector"].as_array().unwrap().len(), DIM);
}

#[tokio::test]
async fn an_embedder_of_another_model_is_refused_with_both_named() {
    let cluster = coordinator(vec![stated_embedding(MODEL, DIM)]).await;
    let console = console(&cluster, Some(provider("other-model", DIM, DIM).await)).await;
    let error = console.check_embedder().await.unwrap_err();
    assert!(
        error.contains("\"other-model\"") && error.contains(&format!("{MODEL:?}")),
        "{error}"
    );
}

#[tokio::test]
async fn an_embedder_of_another_width_is_refused_with_both_named() {
    let cluster = coordinator(vec![stated_embedding(MODEL, DIM)]).await;
    let console = console(&cluster, Some(provider(MODEL, 2 * DIM, 2 * DIM).await)).await;
    let error = console.check_embedder().await.unwrap_err();
    assert!(
        error.contains(&format!("({} dimensions)", 2 * DIM))
            && error.contains(&format!("({DIM} dimensions)")),
        "{error}"
    );
}

#[tokio::test]
async fn a_shard_that_states_no_embedding_refuses_the_embedder() {
    let cluster = coordinator(vec![stated_embedding(MODEL, DIM), NodeConfig::default()]).await;
    let console = console(&cluster, Some(provider(MODEL, DIM, DIM).await)).await;
    let error = console.check_embedder().await.unwrap_err();
    assert!(
        error.contains("shard 1") && error.contains("states no embedding"),
        "{error}"
    );
}

#[tokio::test]
async fn a_console_without_an_embedder_has_nothing_to_check() {
    let cluster = coordinator(vec![NodeConfig::default()]).await;
    let console = console(&cluster, None).await;
    assert_eq!(console.check_embedder().await.unwrap(), None);
}

/// A provider whose vectors are not the width it reports did not produce
/// them with the model it names: no vector and no model are returned. For a
/// KServe provider the turbo client refuses first ("embedding response
/// dimension 9 differs from model metadata 8"); the console's own width
/// check in `embed_vector_with_model` is the second guard behind it.
#[tokio::test]
async fn a_vector_wider_than_the_reported_width_is_refused() {
    let cluster = coordinator(vec![stated_embedding(MODEL, DIM)]).await;
    let console = console(&cluster, Some(provider(MODEL, DIM, DIM + 1).await)).await;
    let (status, body) = preview(serve(console).await, "court opinion").await;
    assert_ne!(status, 200, "{body}");
    assert!(
        body.get("vector").is_none() && body.get("model").is_none(),
        "{body}"
    );
    let message = body["message"].as_str().unwrap_or_default();
    assert!(
        message.contains(&DIM.to_string()) && message.contains(&(DIM + 1).to_string()),
        "{message}"
    );
}

/// The coordinator answers no shard: the check names that it could not
/// compare, and the shard's error, instead of passing.
#[tokio::test]
async fn no_answering_shard_is_not_a_pass() {
    let dead = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", dead.local_addr().unwrap());
    drop(dead);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cluster = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(
        Server::builder()
            .add_service(CoordinatorServiceImpl::into_server(
                CoordinatorServiceImpl::new(vec![addr.clone()]),
                MAX_MESSAGE_BYTES,
            ))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let console = console(&cluster, Some(provider(MODEL, DIM, DIM).await)).await;
    let error = console.check_embedder().await.unwrap_err();
    assert!(
        error.contains("no shard answered") && error.contains(&addr),
        "{error}"
    );
}
