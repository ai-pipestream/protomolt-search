//! A node from before nodes checked which shard a call is meant for: it reads
//! past the name a call carries, and does not say which shard it is. And a relay
//! from before relays said what their first reads lack.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use http_body_util::BodyExt;
use pipestream_search::harness::nodelay_incoming;
use pipestream_search::node::{NodeServiceImpl, WhileOpen};
use pipestream_search::pb::node_service_server::NodeServiceServer;
use pipestream_search::pb::{
    Bm25QueryRequest, Bm25QueryResponse, BrowseShardRequest, BrowseShardResponse,
    GetVectorBackendRequest, GetVectorBackendResponse, HealthResponse, ShardLegsRequest,
    ShardLegsResponse, TermStatsRequest, TermStatsResponse,
};
use pipestream_search::relay::RelayService;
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
    let frames = [
        Ok::<_, Status>(http_body::Frame::data(framed(&message))),
        Ok(http_body::Frame::trailers(trailers)),
    ];
    let frames = http_body_util::StreamBody::new(tokio_stream::iter(frames));
    http::Response::from_parts(head, Body::new(frames))
}

/// `message` as a gRPC body carries it.
fn framed(message: &impl prost::Message) -> bytes::Bytes {
    let mut frame = vec![0u8];
    frame.extend((message.encoded_len() as u32).to_be_bytes());
    message.encode(&mut frame).expect("a Vec grows as needed");
    frame.into()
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

/// What an older relay does not know yet.
#[derive(Clone, Copy, PartialEq)]
pub enum Lacks {
    /// To say what any answer lacks.
    Losses,
    /// To take names of nodes to leave out in the calls that score a text.
    KeywordNames,
    /// To take them in the call for the legs of a hybrid search.
    HybridNames,
}

#[derive(Clone)]
struct OlderRelay(NodeServiceServer<RelayService>, Lacks);

impl tonic::server::NamedService for OlderRelay {
    const NAME: &'static str =
        <NodeServiceServer<RelayService> as tonic::server::NamedService>::NAME;
}

impl Service<http::Request<Body>> for OlderRelay {
    type Response = http::Response<Body>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    /// The relay reads past the fields it does not know, and never answers with one.
    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        macro_rules! without_new_fields {
            ($relay:expr, $request:expr, $asked:ty, $answered:ty) => {{
                let request = read_past($request, |asked: &mut $asked| {
                    asked.allow_partial_results = false;
                    asked.caller_timeout_ms = None;
                });
                let answer = $relay.call(request.await).await?;
                if answer.headers().contains_key("grpc-status") {
                    return Ok(answer);
                }
                let silence = |answered: &mut $answered| {
                    answered.coverage = None;
                    assert!(answered.issues.is_empty());
                };
                edited(answer, silence).await
            }};
        }
        let (mut relay, lacks) = (self.0.clone(), self.1);
        Box::pin(async move {
            let path = request.uri().path().to_string();
            Ok(match path.rsplit('/').next() {
                Some("ShardLegs") => {
                    let request = read_past(request, |asked: &mut ShardLegsRequest| {
                        asked.left_out.clear();
                        asked.allow_partial_results = false;
                    });
                    let answer = relay.call(request.await).await?;
                    if answer.headers().contains_key("grpc-status") {
                        return Ok(answer);
                    }
                    let silence = |answered: &mut ShardLegsResponse| answered.coverage = None;
                    edited(answer, silence).await
                }
                _ if lacks == Lacks::HybridNames => relay.call(request).await?,
                Some("Bm25Query") => {
                    let request = read_past(request, |asked: &mut Bm25QueryRequest| {
                        asked.left_out.clear();
                        asked.allow_partial_results = false;
                        asked.caller_timeout_ms = None;
                    });
                    let answer = relay.call(request.await).await?;
                    if answer.headers().contains_key("grpc-status") {
                        return Ok(answer);
                    }
                    let silence = |answered: &mut Bm25QueryResponse| answered.coverage = None;
                    edited(answer, silence).await
                }
                _ if lacks == Lacks::KeywordNames => relay.call(request).await?,
                Some("TermStats") => {
                    without_new_fields!(relay, request, TermStatsRequest, TermStatsResponse)
                }
                Some("GetVectorBackend") => without_new_fields!(
                    relay,
                    request,
                    GetVectorBackendRequest,
                    GetVectorBackendResponse
                ),
                Some("BrowseShard") => {
                    without_new_fields!(relay, request, BrowseShardRequest, BrowseShardResponse)
                }
                _ => relay.call(request).await?,
            })
        })
    }
}

/// `request` with its one message changed by `edit`.
async fn read_past<M: prost::Message + Default>(
    request: http::Request<Body>,
    edit: impl FnOnce(&mut M),
) -> http::Request<Body> {
    let (head, body) = request.into_parts();
    let body = body.collect().await.expect("a whole request").to_bytes();
    let mut message = M::decode(&body[5..]).expect("one uncompressed message");
    edit(&mut message);
    http::Request::from_parts(head, Body::new(http_body_util::Full::new(framed(&message))))
}

/// Serve `relay` on 127.0.0.1:0 as an older version of itself, which `lacks`
/// something. Returns its `http://` address.
pub async fn serve_older_relay(relay: RelayService, lacks: Lacks) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let server = tonic::transport::Server::builder()
        .add_service(OlderRelay(relay.into_server(MAX_MESSAGE_BYTES), lacks))
        .serve_with_incoming(nodelay_incoming(listener));
    tokio::spawn(server);
    addr
}
