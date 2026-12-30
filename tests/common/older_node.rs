//! A node from before nodes checked which shard a call is meant for: it reads
//! past the name a call carries, and does not say which shard it is.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use http_body_util::BodyExt;
use pipestream_search::harness::nodelay_incoming;
use pipestream_search::node::{NodeServiceImpl, WhileOpen};
use pipestream_search::pb::node_service_server::NodeServiceServer;
use pipestream_search::pb::{GetVectorBackendResponse, HealthResponse};
use pipestream_search::MAX_MESSAGE_BYTES;
use tokio::task::JoinHandle;
use tonic::body::Body;
use tonic::codegen::{http, Service};
use tonic::Status;

#[derive(Clone)]
struct OlderNode(WhileOpen<NodeServiceServer<NodeServiceImpl>>);

impl tonic::server::NamedService for OlderNode {
    const NAME: &'static str =
        <NodeServiceServer<NodeServiceImpl> as tonic::server::NamedService>::NAME;
}

impl Service<http::Request<Body>> for OlderNode {
    type Response = http::Response<Body>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, mut request: http::Request<Body>) -> Self::Future {
        request.headers_mut().remove("x-protomolt-shard-bin");
        let path = request.uri().path().to_string();
        let answer = self.0.call(request);
        Box::pin(async move {
            let answer = answer.await?;
            Ok(match path.rsplit('/').next() {
                Some("Health") => {
                    edited(answer, |health: &mut HealthResponse| health.shard = None).await
                }
                Some("GetVectorBackend") => {
                    let silence = |backend: &mut GetVectorBackendResponse| backend.shard = None;
                    edited(answer, silence).await
                }
                _ => answer,
            })
        })
    }
}

/// `answer` with its one message changed by `edit`.
async fn edited<M: prost::Message + Default>(
    answer: http::Response<Body>,
    edit: impl FnOnce(&mut M),
) -> http::Response<Body> {
    let (head, body) = answer.into_parts();
    let body = body.collect().await.expect("the node answers");
    let trailers = body.trailers().cloned().expect("a call ends in trailers");
    let mut message = M::decode(&body.to_bytes()[5..]).expect("one uncompressed message");
    edit(&mut message);
    let mut frame = vec![0u8];
    frame.extend((message.encoded_len() as u32).to_be_bytes());
    message.encode(&mut frame).expect("a Vec grows as needed");
    let frames = [
        Ok::<_, Status>(http_body::Frame::data(bytes::Bytes::from(frame))),
        Ok(http_body::Frame::trailers(trailers)),
    ];
    let frames = http_body_util::StreamBody::new(tokio_stream::iter(frames));
    http::Response::from_parts(head, Body::new(frames))
}

/// Serve `node` on 127.0.0.1:0 as an older version of itself. Returns its
/// `http://` address and the server task.
pub async fn serve_older(
    node: NodeServiceImpl,
) -> (String, JoinHandle<Result<(), tonic::transport::Error>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let service = OlderNode(NodeServiceImpl::into_server(node, MAX_MESSAGE_BYTES));
    let server = tonic::transport::Server::builder()
        .add_service(service)
        .serve_with_incoming(nodelay_incoming(listener));
    (addr, tokio::spawn(server))
}
