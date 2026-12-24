//! Floors that reach a node or a relay after its scan: thousands of them
//! leave the connection open for the calls on it, and a sender that never
//! stops is reset.

mod common;

use std::time::{Duration, Instant};

use common::{start_node, unit_vectors, BIT_WIDTH, DIM};
use pipestream_search::harness::start_relay;
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    search_shard_request, search_shard_response, stream_search_request, stream_search_response,
    FloorUpdate, SearchShardRequest, StartShardSearch, StartStreamSearch, StreamSearchRequest,
};
use pipestream_search::vector::{VectorIndex, EMBEDDED_TURBOVEC};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Endpoint};

const ROWS: usize = 64;
/// Calls that share a connection, and the late floors each sends. A
/// connection that counts each floor for good is closed after about 8,700.
const CALLS: usize = 16;
const FLOORS: usize = 1_000;

async fn node() -> String {
    let mut index = VectorIndex::create(EMBEDDED_TURBOVEC, DIM, BIT_WIDTH).unwrap();
    index
        .add(&unit_vectors(ROWS, DIM, 0x1A7E_F100), DIM)
        .unwrap();
    index.prepare().unwrap();
    let config = NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        ..Default::default()
    };
    start_node(index, config).await.0
}

/// A client that lets a server send nothing of an answer before it reads
/// it, so that the call is still open when the scan is long over.
async fn connect(addr: &str) -> NodeServiceClient<Channel> {
    let endpoint = Endpoint::from_shared(addr.to_string()).unwrap();
    let channel = endpoint.initial_stream_window_size(1).connect().await;
    NodeServiceClient::new(channel.unwrap())
}

#[derive(Clone, Copy, Debug)]
enum Rpc {
    StreamSearch,
    SearchShard,
}

fn stream_start() -> StreamSearchRequest {
    StreamSearchRequest {
        payload: Some(stream_search_request::Payload::Start(StartStreamSearch {
            vector: unit_vectors(1, DIM, 0x1A7E_F101),
            vector_field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            ..Default::default()
        })),
    }
}

fn stream_floor() -> StreamSearchRequest {
    StreamSearchRequest {
        payload: Some(stream_search_request::Payload::FloorUpdate(FloorUpdate {
            floor: -1.0,
        })),
    }
}

fn shard_start() -> SearchShardRequest {
    SearchShardRequest {
        payload: Some(search_shard_request::Payload::Start(StartShardSearch {
            vector: unit_vectors(1, DIM, 0x1A7E_F101),
            k: 5,
            vector_field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            ..Default::default()
        })),
    }
}

fn shard_floor() -> SearchShardRequest {
    SearchShardRequest {
        payload: Some(search_shard_request::Payload::FloorUpdate(FloorUpdate {
            floor: -1.0,
        })),
    }
}

/// Send `floor` `FLOORS` times to a call that has answered but whose answer
/// is not read yet. They leave one at a time, as a coordinator's do: two that
/// are ready together would share a frame.
async fn send_late<M: Clone + Send + 'static>(tx: mpsc::Sender<M>, floor: M) {
    tokio::time::sleep(Duration::from_millis(300)).await;
    for sent in 0..FLOORS {
        tokio::time::sleep(Duration::from_millis(1)).await;
        let sending = tx.send(floor.clone()).await;
        assert!(
            sending.is_ok(),
            "the call was gone after {sent} late floors"
        );
    }
}

/// One `StreamSearch` that `FLOORS` floors reach after its scan.
async fn stream_call(mut client: NodeServiceClient<Channel>) -> Result<(), tonic::Status> {
    let (tx, rx) = mpsc::channel(1);
    tx.try_send(stream_start()).unwrap();
    let mut answer = client.stream_search(ReceiverStream::new(rx)).await?;
    send_late(tx, stream_floor()).await;
    let mut certified = false;
    while let Some(message) = answer.get_mut().message().await? {
        if let Some(stream_search_response::Payload::Summary(summary)) = message.payload {
            certified = summary.certified();
        }
    }
    assert!(certified, "the stream ended without its summary");
    Ok(())
}

/// The same over `SearchShard`.
async fn shard_call(mut client: NodeServiceClient<Channel>) -> Result<(), tonic::Status> {
    let (tx, rx) = mpsc::channel(1);
    tx.try_send(shard_start()).unwrap();
    let mut answer = client.search_shard(ReceiverStream::new(rx)).await?;
    send_late(tx, shard_floor()).await;
    let mut rows = 0;
    while let Some(message) = answer.get_mut().message().await? {
        if let Some(search_shard_response::Payload::Done(done)) = message.payload {
            rows = done.hits.len();
        }
    }
    assert_eq!(rows, 5, "the call ended without its Done");
    Ok(())
}

async fn check_late_floors(addr: &str) {
    for rpc in [Rpc::StreamSearch, Rpc::SearchShard] {
        let client = connect(addr).await;
        let calls = (0..CALLS).map(|_| {
            let client = client.clone();
            tokio::spawn(async move {
                match rpc {
                    Rpc::StreamSearch => stream_call(client).await,
                    Rpc::SearchShard => shard_call(client).await,
                }
            })
        });
        for call in calls.collect::<Vec<_>>() {
            let answered = call.await.unwrap();
            answered.unwrap_or_else(|e| panic!("{rpc:?}: {e:?}"));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_floors_leave_a_nodes_connection_open() {
    check_late_floors(&node().await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_floors_leave_a_relays_connection_open() {
    let (relay, _relay, _handle) = start_relay(vec![node().await]).await;
    check_late_floors(&relay).await;
}

/// A sender that goes on for good after its answer has its stream reset,
/// and the connection serves the next call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sender_that_never_stops_is_reset() {
    let leaf = node().await;
    let (relay, _relay, _handle) = start_relay(vec![leaf.clone()]).await;
    for addr in [leaf, relay] {
        let mut client = NodeServiceClient::connect(addr).await.unwrap();
        let (tx, rx) = mpsc::channel(1);
        let (shard_tx, shard_rx) = mpsc::channel(1);
        let feed = async {
            tx.send(stream_start()).await.unwrap();
            shard_tx.send(shard_start()).await.unwrap();
        };
        let mut other = client.clone();
        let (_, stream, shard) = tokio::join!(
            feed,
            client.stream_search(ReceiverStream::new(rx)),
            other.search_shard(ReceiverStream::new(shard_rx))
        );
        // Held, not dropped: only the server can end these calls.
        let (_stream, _shard) = (stream.unwrap(), shard.unwrap());
        let started = Instant::now();
        let mut every = tokio::time::interval(Duration::from_millis(20));
        while !(tx.is_closed() && shard_tx.is_closed()) {
            assert!(started.elapsed() < Duration::from_secs(20), "never reset");
            every.tick().await;
            let _ = tx.try_send(stream_floor());
            let _ = shard_tx.try_send(shard_floor());
        }
        stream_call(client).await.unwrap();
    }
}
