//! A write to several shards of which one refuses its part or does not answer.

use super::replication_and_routing::{routed_bind, routed_nodes, RoutedPair, SPLIT};
use super::*;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::node_service_server::NodeServiceServer;
use pipestream_search::pb::shard_write_outcome::Outcome;
use pipestream_search::write_outcome::routed_write_failure;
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
/// `near` holds more documents than now, or never. All other calls go straight through.
#[derive(Clone)]
struct WritesComeLast {
    near: String,
    now: u64,
    far: Channel,
    ever: bool,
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
        let Self {
            near,
            now,
            far,
            ever,
        } = self.clone();
        Box::pin(async move {
            let is_write = request.uri().path().ends_with("/IngestMapped");
            if is_write && !ever {
                std::future::pending::<()>().await;
            }
            while is_write && documents_of(&near).await <= now {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Ok(far.oneshot(request).await.expect("the node answers"))
        })
    }
}

/// Serve the node at `far` behind [`WritesComeLast`].
async fn writes_come_last(near: String, far: &str, ever: bool) -> String {
    let now = documents_of(&near).await;
    let far = Channel::from_shared(far.to_string()).unwrap();
    let far = far.connect().await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(WritesComeLast {
                near,
                now,
                far,
                ever,
            })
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

/// A routed write of one document to each of `shards`.
fn write_to(shards: &[usize]) -> Vec<RoutedIngestMappedRequest> {
    let key_of = |shard: usize| {
        let mut keys = (0..).map(|i| format!("law.v1.Case/case-{i}").into_bytes());
        let is_there = |key: &Vec<u8>| {
            usize::from(pipestream_search::coordinator::stable_routing_hash(key) > SPLIT) == shard
        };
        keys.find(is_there).unwrap()
    };
    let document = |&shard: &usize| RoutedIngestMappedRequest {
        payload: Some(routed_ingest_mapped_request::Payload::Document(
            RoutedMappedDocument {
                stable_key: key_of(shard),
                document: doc(shard).encode(),
            },
        )),
    };
    let documents = shards.iter().map(document);
    std::iter::once(routed_bind(10, bind()))
        .chain(documents)
        .collect()
}

/// What the error of a routed write says of each shard that had a part.
fn outcomes(error: &tonic::Status) -> Vec<(u32, Outcome)> {
    let failure = routed_write_failure(error).expect("the error says what each shard has");
    let told = failure.shards.iter();
    told.map(|it| (it.shard, it.outcome())).collect()
}

#[tokio::test]
async fn a_routed_write_that_one_shard_refused_says_which_one_has_its_part() {
    let (nodes, analysis) = routed_nodes().await;
    let _open = keep_busy(&nodes[1]).await;
    let late = writes_come_last(nodes[0].clone(), &nodes[1], true).await;
    let mut pair = RoutedPair::over(vec![nodes[0].clone(), late], analysis).await;

    // The first shard has stored its document before the second one refuses.
    let both = tokio_stream::iter(write_to(&[0, 1]));
    let refused = pair.client.routed_ingest_mapped(both).await.unwrap_err();
    assert_eq!(documents_of(&nodes[0]).await, 1);
    assert_eq!(documents_of(&nodes[1]).await, 0);
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
    let told = outcomes(&refused);
    assert_eq!(told, [(0, Outcome::Stored), (1, Outcome::NothingStored)]);

    // Nothing went to another shard, so the busy one speaks for the whole write.
    let one = tokio_stream::iter(write_to(&[1]));
    let refused = pair.client.routed_ingest_mapped(one).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Aborted, "{refused}");
    assert_eq!(outcomes(&refused), [(1, Outcome::NothingStored)]);
}

/// The refusal comes at once, so an answer that did not wait for the other shard would not
/// know that it stores its part.
#[tokio::test]
async fn a_shard_whose_documents_wait_for_vectors_turns_down_a_part_only() {
    let (nodes, analysis) = routed_nodes().await;
    let mut pair = RoutedPair::over(nodes.clone(), analysis).await;
    let both = tokio_stream::iter(write_to(&[0, 1]));
    pair.client.routed_ingest_mapped(both).await.unwrap();

    let mut second = NodeServiceClient::connect(nodes[1].clone()).await.unwrap();
    let document = AddDocumentsRequest {
        text: "a case whose vector comes later".into(),
        analysis: Some(pipestream_search::analyzer::body_spec()),
        ..Default::default()
    };
    let documents = tokio_stream::iter([document]);
    second.add_documents(documents).await.unwrap();

    // Alone, the write can wait for its turn.
    let one = tokio_stream::iter(write_to(&[1]));
    let refused = pair.client.routed_ingest_mapped(one).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unavailable, "{refused}");
    assert_eq!(documents_of(&nodes[1]).await, 2);

    let both = tokio_stream::iter(write_to(&[0, 1]));
    let refused = pair.client.routed_ingest_mapped(both).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
    let told = outcomes(&refused);
    assert_eq!(told, [(0, Outcome::Stored), (1, Outcome::NothingStored)]);
    assert_eq!(documents_of(&nodes[0]).await, 2);
}

#[tokio::test]
async fn a_shard_that_does_not_answer_is_named_before_the_caller_gives_up() {
    let (nodes, analysis) = routed_nodes().await;
    let silent = writes_come_last(nodes[0].clone(), &nodes[1], false).await;
    let mut pair = RoutedPair::over(vec![nodes[0].clone(), silent], analysis).await;
    let mut both = tonic::Request::new(tokio_stream::iter(write_to(&[0, 1])));
    both.set_timeout(Duration::from_secs(5));
    let error = pair.client.routed_ingest_mapped(both).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");
    let told = outcomes(&error);
    assert_eq!(told, [(0, Outcome::Stored), (1, Outcome::Unknown)]);
    assert_eq!(documents_of(&nodes[0]).await, 1);
}

/// The node stores documents while the others still come. So a part that breaks off after
/// some of them is not one that stored nothing.
#[tokio::test]
async fn a_routed_part_that_breaks_off_in_the_middle_is_not_known() {
    let (nodes, analysis) = routed_nodes().await;
    let mut pair = RoutedPair::over(nodes.clone(), analysis).await;
    let to_first =
        |key: &Vec<u8>| pipestream_search::coordinator::stable_routing_hash(key) <= SPLIT;
    let mut keys = (0..).map(|at: u64| format!("law.v1.Case/case-{at}").into_bytes());
    let key = keys.find(to_first).unwrap();
    let document = |document: Vec<u8>| RoutedIngestMappedRequest {
        payload: Some(routed_ingest_mapped_request::Payload::Document(
            RoutedMappedDocument {
                stable_key: key.clone(),
                document,
            },
        )),
    };
    let mut stream = vec![routed_bind(10, bind())];
    stream.extend((0..600).map(|at| document(doc(at % 6).encode())));
    stream.push(document(vec![0xff; 7]));
    let broken = pair.client.routed_ingest_mapped(tokio_stream::iter(stream));
    let error = broken.await.unwrap_err();
    let told = routed_write_failure(&error).unwrap().shards;
    assert_eq!(told[0].outcome(), Outcome::Unknown, "{error:?}");
    assert!(documents_of(&nodes[0]).await > 0);
}
