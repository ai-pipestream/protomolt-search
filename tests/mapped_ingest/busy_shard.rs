//! A write to several shards while one of them is busy with another stream.

use super::replication_and_routing::{routed_bind, routed_nodes, RoutedPair, SPLIT};
use super::*;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::node_service_server::NodeServiceServer;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tonic::body::Body;
use tonic::codegen::http;
use tonic::server::NamedService;
use tonic::transport::Channel;
use tower::ServiceExt;

/// How many documents the node at `addr` holds.
pub(crate) async fn documents_of(addr: &str) -> u64 {
    let mut node = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let health = node.health(HealthRequest {}).await.unwrap().into_inner();
    health.document_slots
}

/// The node behind `far`, which a mapped write reaches only once the one at
/// `near` holds a document. All other calls go straight through.
#[derive(Clone)]
struct WritesComeLast {
    near: String,
    far: Channel,
}

impl NamedService for WritesComeLast {
    const NAME: &'static str = <NodeServiceServer<NodeServiceImpl> as NamedService>::NAME;
}

impl tower::Service<http::Request<Body>> for WritesComeLast {
    type Response = http::Response<Body>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let Self { near, far } = self.clone();
        Box::pin(async move {
            while request.uri().path().ends_with("/IngestMapped") && documents_of(&near).await == 0
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Ok(far.oneshot(request).await.expect("the node answers"))
        })
    }
}

/// Serve the node at `far` behind [`WritesComeLast`].
async fn writes_come_last(near: String, far: &str) -> String {
    let far = Channel::from_shared(far.to_string()).unwrap();
    let far = far.connect().await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(WritesComeLast { near, far })
            .serve_with_incoming(pipestream_search::harness::nodelay_incoming(listener)),
    );
    addr
}

/// A stream that stays open on the node at `addr`, which takes one at a time.
async fn keep_busy(addr: &str) -> tokio::sync::mpsc::Sender<AddDocumentsRequest> {
    let node = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    loop {
        let (open, sent) = tokio::sync::mpsc::channel(1);
        let mut holder = node.clone();
        let held = tokio::spawn(async move {
            let sent = tokio_stream::wrappers::ReceiverStream::new(sent);
            holder.add_documents(sent).await
        });
        // Ends when the stream above was the one refused, because the question
        // was there first.
        while !held.is_finished() {
            let asked = node.clone().add_documents(tokio_stream::empty()).await;
            if asked.is_err_and(|refusal| refusal.code() == tonic::Code::Aborted) {
                return open;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

#[tokio::test]
async fn a_routed_write_that_one_shard_refused_does_not_say_that_nothing_is_stored() {
    let (nodes, analysis) = routed_nodes().await;
    let _open = keep_busy(&nodes[1]).await;
    let late = writes_come_last(nodes[0].clone(), &nodes[1]).await;
    let mut pair = RoutedPair::over(vec![nodes[0].clone(), late], analysis).await;
    let key_of = |shard: usize| {
        let mut keys = (0..).map(|i| format!("law.v1.Case/case-{i}").into_bytes());
        let is_there = |key: &Vec<u8>| {
            usize::from(pipestream_search::coordinator::stable_routing_hash(key) > SPLIT) == shard
        };
        keys.find(is_there).unwrap()
    };
    let document = |shard: usize| RoutedIngestMappedRequest {
        payload: Some(routed_ingest_mapped_request::Payload::Document(
            RoutedMappedDocument {
                stable_key: key_of(shard),
                document: doc(shard).encode(),
            },
        )),
    };

    // The first shard has stored its document before the second one refuses.
    let both = tokio_stream::iter([routed_bind(10, bind()), document(0), document(1)]);
    let refused = pair.client.routed_ingest_mapped(both).await.unwrap_err();
    assert_eq!(documents_of(&nodes[0]).await, 1);
    assert_eq!(documents_of(&nodes[1]).await, 0);
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
    let told = "other shards can have stored their part of this write";
    assert!(refused.message().contains(told), "{refused}");

    // Nothing went to another shard, so the busy one speaks for the whole write.
    let one = tokio_stream::iter([routed_bind(10, bind()), document(1)]);
    let refused = pair.client.routed_ingest_mapped(one).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Aborted, "{refused}");
}
