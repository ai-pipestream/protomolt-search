//! Floors that arrive after a scan, on the three routes that take floors, on
//! a node and through a relay. The HTTP/2 library closes a connection whose
//! small messages pile up unread, with every other call on it. The server's
//! connection window is small here, so that 139 unread floors are enough
//! where 8,700 are with the usual one, and a call has sent its few long
//! before the server's five seconds of patience are over, also on a machine
//! that is short of processor time.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::mock::start_mock_analysis;
use common::unit_vectors;
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::{embedded_backend_request, test_embedding, TEST_MODEL};
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    bm25_query_stream_request, bm25_query_stream_response, search_shard_request,
    search_shard_response, stream_search_request, stream_search_response, AddDocumentsRequest,
    AddVectorsRequest, Bm25QueryRequest, Bm25QueryStreamRequest, FloorUpdate, SearchShardRequest,
    StartShardSearch, StartStreamSearch, StreamSearchRequest, TermStatsRequest,
};
use pipestream_search::relay::RelayService;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::transport::server::Router;
use tonic::transport::{Channel, Endpoint, Server};

const DIM: usize = 32;
const ROWS: usize = 40;
/// HTTP/2's smallest connection window. The library closes a connection
/// once its unread small messages have used half of it, about 139 floors.
const WINDOW: u32 = 65_535;
/// Calls one after another on a connection, and the late floors of each.
const CALLS: usize = 6;
const FLOORS: usize = 50;

async fn serve(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(router.serve_with_incoming(TcpListenerStream::new(listener)));
    addr
}

fn server() -> Server {
    Server::builder().initial_connection_window_size(WINDOW)
}

/// A node with texts and vectors, and a relay over it.
async fn node_and_relay() -> [String; 2] {
    let (analysis, _mock) = start_mock_analysis().await;
    let vectors = unit_vectors(ROWS, DIM, 0x1A7E_F100);
    let (shift, scale) = common::fit_calibration(DIM, 4, &vectors);
    let config = NodeConfig {
        vector_embedding: test_embedding(DIM),
        analysis_addr: Some(analysis),
        ..Default::default()
    };
    let text = |row| AddDocumentsRequest {
        text: format!("zebra number {row}"),
        ..Default::default()
    };
    let service = NodeServiceImpl::new(None, config).into_server(64 << 20);
    let node = serve(server().add_service(service)).await;
    let mut client = NodeServiceClient::connect(node.clone()).await.unwrap();
    let backend = embedded_backend_request(DIM, 4, &shift, &scale);
    client.configure_vector_backend(backend).await.unwrap();
    let docs: Vec<_> = (0..ROWS).map(text).collect();
    client
        .add_documents(tokio_stream::iter(docs))
        .await
        .unwrap();
    let vectors = AddVectorsRequest::vectors_only(vectors, DIM as u32);
    client
        .add_vectors(tokio_stream::iter([vectors]))
        .await
        .unwrap();
    let relay = RelayService::new(Arc::new(CoordinatorServiceImpl::new(vec![node.clone()])));
    let relay = serve(server().add_service(relay.into_server(64 << 20))).await;
    [node, relay]
}

/// A route that takes floors: its messages and the end of its answer.
trait Route {
    type Request: Clone + Send + 'static;
    const NAME: &'static str;
    fn floor(floor: FloorUpdate) -> Self::Request;
    /// Send `requests` and return whether the answer is whole, once `late`
    /// has run between the first word of the answer and the rest.
    async fn call(
        client: NodeServiceClient<Channel>,
        requests: ReceiverStream<Self::Request>,
        late: impl std::future::Future<Output = ()>,
    ) -> Result<bool, tonic::Status>;
    async fn start(client: &mut NodeServiceClient<Channel>) -> Self::Request;
}

struct Stream;
struct Shard;
struct Words;

impl Route for Stream {
    type Request = StreamSearchRequest;
    const NAME: &'static str = "StreamSearch";
    fn floor(floor: FloorUpdate) -> StreamSearchRequest {
        let payload = Some(stream_search_request::Payload::FloorUpdate(floor));
        StreamSearchRequest { payload }
    }
    async fn start(_: &mut NodeServiceClient<Channel>) -> StreamSearchRequest {
        let start = StartStreamSearch {
            vector: unit_vectors(1, DIM, 0x1A7E_F101),
            vector_field: "vector".into(),
            embedding_model: TEST_MODEL.into(),
            ..Default::default()
        };
        let payload = Some(stream_search_request::Payload::Start(start));
        StreamSearchRequest { payload }
    }
    async fn call(
        mut client: NodeServiceClient<Channel>,
        requests: ReceiverStream<StreamSearchRequest>,
        late: impl std::future::Future<Output = ()>,
    ) -> Result<bool, tonic::Status> {
        let mut answer = client.stream_search(requests).await?.into_inner();
        late.await;
        let mut whole = false;
        while let Some(message) = answer.message().await? {
            if let Some(stream_search_response::Payload::Summary(end)) = message.payload {
                whole = end.certified();
            }
        }
        Ok(whole)
    }
}

impl Route for Shard {
    type Request = SearchShardRequest;
    const NAME: &'static str = "SearchShard";
    fn floor(floor: FloorUpdate) -> SearchShardRequest {
        let payload = Some(search_shard_request::Payload::FloorUpdate(floor));
        SearchShardRequest { payload }
    }
    async fn start(_: &mut NodeServiceClient<Channel>) -> SearchShardRequest {
        let start = StartShardSearch {
            vector: unit_vectors(1, DIM, 0x1A7E_F101),
            k: 5,
            vector_field: "vector".into(),
            embedding_model: TEST_MODEL.into(),
            ..Default::default()
        };
        let payload = Some(search_shard_request::Payload::Start(start));
        SearchShardRequest { payload }
    }
    async fn call(
        mut client: NodeServiceClient<Channel>,
        requests: ReceiverStream<SearchShardRequest>,
        late: impl std::future::Future<Output = ()>,
    ) -> Result<bool, tonic::Status> {
        let mut answer = client.search_shard(requests).await?.into_inner();
        late.await;
        let mut whole = false;
        while let Some(message) = answer.message().await? {
            if let Some(search_shard_response::Payload::Done(done)) = message.payload {
                whole = done.hits.len() == 5;
            }
        }
        Ok(whole)
    }
}

impl Route for Words {
    type Request = Bm25QueryStreamRequest;
    const NAME: &'static str = "Bm25QueryStream";
    fn floor(floor: FloorUpdate) -> Bm25QueryStreamRequest {
        let payload = Some(bm25_query_stream_request::Payload::FloorUpdate(floor));
        Bm25QueryStreamRequest { payload }
    }
    async fn start(client: &mut NodeServiceClient<Channel>) -> Bm25QueryStreamRequest {
        let terms = vec!["zebra".to_string(), "number".into()];
        let ask = TermStatsRequest {
            terms: terms.clone(),
            ..Default::default()
        };
        let stats = client.term_stats(ask).await.unwrap().into_inner();
        let start = Bm25QueryRequest {
            terms,
            k: 5,
            expected_stats_epoch: stats.stats_epoch,
            expected_stats_incarnation: stats.stats_incarnation,
            global_doc_count: stats.doc_count,
            global_total_doc_length: stats.total_doc_length,
            global_doc_frequencies: stats.doc_frequencies,
            ..Default::default()
        };
        let payload = Some(bm25_query_stream_request::Payload::Start(start));
        Bm25QueryStreamRequest { payload }
    }
    async fn call(
        mut client: NodeServiceClient<Channel>,
        requests: ReceiverStream<Bm25QueryStreamRequest>,
        late: impl std::future::Future<Output = ()>,
    ) -> Result<bool, tonic::Status> {
        let mut answer = client.bm25_query_stream(requests).await?.into_inner();
        late.await;
        let mut whole = false;
        while let Some(message) = answer.message().await? {
            if let Some(bm25_query_stream_response::Payload::Completion(end)) = message.payload {
                whole = end.certified();
            }
        }
        Ok(whole)
    }
}

/// `CALLS` calls that `FLOORS` floors each reach after their scan, over one
/// connection.
async fn late_floors<R: Route>(addr: &str) {
    // A server may send one byte of an answer before the client reads it, so
    // a call is still open when its scan is over.
    let endpoint = Endpoint::from_shared(addr.to_string()).unwrap();
    let held = endpoint.initial_stream_window_size(1).connect().await;
    let client = NodeServiceClient::new(held.unwrap());
    let mut plain = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let start = R::start(&mut plain).await;
    for call in 0..CALLS {
        let (tx, rx) = mpsc::channel(1);
        tx.try_send(start.clone()).ok().unwrap();
        let late = async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            for sent in 0..FLOORS {
                // One at a time: two that are ready together share a frame.
                tokio::time::sleep(Duration::from_millis(1)).await;
                let gone = tx
                    .send(R::floor(FloorUpdate { floor: 1e-6 }))
                    .await
                    .is_err();
                assert!(!gone, "call {call} was gone after {sent} late floors");
            }
        };
        let whole = R::call(client.clone(), ReceiverStream::new(rx), late).await;
        let whole = whole.unwrap_or_else(|e| panic!("{} call {call}: {e:?}", R::NAME));
        assert!(whole, "{} call {call} ended without its last word", R::NAME);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_floors_leave_the_connection_open_on_every_route() {
    for addr in node_and_relay().await {
        late_floors::<Stream>(&addr).await;
        late_floors::<Shard>(&addr).await;
        late_floors::<Words>(&addr).await;
    }
}

/// A sender that goes on for good after its scan has its stream reset, while
/// the caller has yet to read the answer. The answer is still whole, and the
/// connection serves the next call.
async fn endless_sender<R: Route>(addr: &str) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let start = R::start(&mut client).await;
    let (tx, rx) = mpsc::channel(1);
    tx.try_send(start.clone()).ok().unwrap();
    let endless = async move {
        let started = Instant::now();
        while !tx.is_closed() {
            let waited = started.elapsed();
            assert!(waited < Duration::from_secs(120), "{} not reset", R::NAME);
            tokio::time::sleep(Duration::from_millis(20)).await;
            let _ = tx.try_send(R::floor(FloorUpdate { floor: 1e-6 }));
        }
    };
    let answer = R::call(client.clone(), ReceiverStream::new(rx), endless).await;
    assert!(answer.unwrap(), "{} lost part of its answer", R::NAME);
    let (tx, rx) = mpsc::channel(1);
    tx.try_send(start).ok().unwrap();
    let next = R::call(client, ReceiverStream::new(rx), async { drop(tx) }).await;
    assert!(next.unwrap(), "{} after the reset", R::NAME);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sender_that_never_stops_is_reset_and_keeps_its_answer() {
    let [node, relay] = node_and_relay().await;
    for addr in [&node, &relay] {
        tokio::join!(
            endless_sender::<Stream>(addr),
            endless_sender::<Shard>(addr),
            endless_sender::<Words>(addr),
        );
    }
}

/// A caller of `Bm25QueryStream` may wait for the response before it sends its
/// start, although the response to a start that came with the call opens with
/// the first message of the scan.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lexical_start_may_wait_for_the_response() {
    for addr in node_and_relay().await {
        let mut client = NodeServiceClient::connect(addr).await.unwrap();
        let start = Words::start(&mut client).await;
        let (tx, rx) = mpsc::channel(1);
        let late = async move { tx.send(start).await.unwrap() };
        let answer = Words::call(client, ReceiverStream::new(rx), late);
        let answer = tokio::time::timeout(Duration::from_secs(60), answer).await;
        assert!(answer.expect("the response waits for the start").unwrap());
    }
}
