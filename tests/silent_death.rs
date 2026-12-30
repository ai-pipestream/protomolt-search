//! An open connection that dies without a word: whoever has it notices and dials again. One
//! that is slow, or cut off for a while, is kept.

use std::time::{Duration, Instant};

use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::start_empty_node;
use pipestream_search::http2::{watching, Channel};
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{ClusterHealthRequest, HealthRequest, RescoreMatryoshkaRequest};
use tokio::sync::watch;
use tonic::transport::Endpoint;
use tonic::Code;

#[path = "common/line.rs"]
mod line;
use line::{Line, Pace, State};
#[path = "silent_death/callers.rs"]
mod callers;
#[path = "silent_death/operators.rs"]
mod operators;

/// How long a connection may be silent before it is given up in any case.
const LIMIT: Duration = Duration::from_secs(20);
/// Less than that: a dead connection is told by another one that is well.
const SOON: Duration = Duration::from_secs(16);

fn channel(line: &Line) -> Channel {
    watching(Endpoint::from_shared(line.addr.clone()).unwrap(), LIMIT)
}

async fn node() -> String {
    start_empty_node(NodeConfig::default()).await.0
}

async fn line(pace: Option<Pace>) -> (watch::Sender<State>, Line) {
    let (state, seen) = watch::channel(State::default());
    (state, Line::to(&node().await, pace, seen).await)
}

/// The connections that are open now die. New ones are well.
fn dies(state: &watch::Sender<State>, line: &Line) {
    state.send_modify(|state| state.dead = line.connections());
}

async fn is_healthy(client: &mut NodeServiceClient<Channel>) -> Result<(), tonic::Status> {
    client.health(HealthRequest {}).await.map(|_| ())
}

/// The next call is answered. One that is made while the dead connection is taken down can
/// still be handed to it, and comes back unsent.
async fn the_next_is_answered(client: &mut NodeServiceClient<Channel>) {
    while let Err(status) = is_healthy(client).await {
        assert_eq!(status.code(), Code::Cancelled, "{status:?}");
    }
}

/// A call that is on its way ends, and the next one is answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dead_connection_is_replaced() {
    let (state, line) = line(None).await;
    let mut client = NodeServiceClient::new(channel(&line));
    is_healthy(&mut client).await.unwrap();
    dies(&state, &line);
    let died = Instant::now();
    let call = tokio::time::timeout(SOON, is_healthy(&mut client)).await;
    let error = call
        .expect("a call waits for a dead connection")
        .unwrap_err();
    assert!(
        matches!(error.code(), Code::Unavailable | Code::Unknown),
        "{error:?}"
    );
    the_next_is_answered(&mut client).await;
    assert!(died.elapsed() < SOON);
}

/// It is found out without a call, so the next one does not have to wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dead_connection_without_calls_is_noticed() {
    let (state, line) = line(None).await;
    let mut client = NodeServiceClient::new(channel(&line));
    is_healthy(&mut client).await.unwrap();
    dies(&state, &line);
    tokio::time::sleep(SOON).await;
    let call = tokio::time::timeout(Duration::from_secs(2), is_healthy(&mut client)).await;
    call.expect("nobody noticed").unwrap();
}

/// Nobody says anything on it but the pings.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quiet_connection_is_kept() {
    let (_state, line) = line(None).await;
    let mut client = NodeServiceClient::new(channel(&line));
    is_healthy(&mut client).await.unwrap();
    tokio::time::sleep(SOON).await;
    is_healthy(&mut client).await.unwrap();
    assert_eq!(line.connections(), 1, "a good connection was replaced");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_coordinator_reaches_its_node_again() {
    let (state, line) = line(None).await;
    let coordinator = CoordinatorServiceImpl::new(vec![line.addr.clone()]);
    let reaches = || async {
        let request = tonic::Request::new(ClusterHealthRequest::default());
        let health = SearchService::cluster_health(&coordinator, request).await;
        health.is_ok_and(|health| health.into_inner().targets.iter().all(|it| it.reachable))
    };
    assert!(reaches().await);
    dies(&state, &line);
    // A probe gives up after 2 s, and the next one goes out on the same connection.
    let again = async { while !reaches().await {} };
    tokio::time::timeout(SOON, again)
        .await
        .expect("the coordinator waits for a dead connection");
}

/// Nothing passes, on new connections either: the other end can be well, and the call is
/// answered as soon as the line is. New connections get through first then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_line_that_is_cut_off_for_a_while_is_kept() {
    let (state, line) = line(None).await;
    let mut client = NodeServiceClient::new(channel(&line));
    is_healthy(&mut client).await.unwrap();
    state.send_modify(|state| state.cut = true);
    let restored = async {
        tokio::time::sleep(Duration::from_secs(12)).await;
        state.send_modify(|state| (state.cut, state.late) = (false, 1));
        tokio::time::sleep(Duration::from_secs(3)).await;
        state.send_modify(|state| state.late = 0);
    };
    let (answer, ()) = tokio::join!(is_healthy(&mut client), restored);
    answer.unwrap();
    // The first of them is the only one that is still in use.
    state.send_modify(|state| state.dead = 1);
    let call = tokio::time::timeout(Duration::from_secs(1), is_healthy(&mut client)).await;
    call.expect_err("the connection was replaced");
}

/// A message of so many bytes, each of which the node has to read.
fn message(bytes: usize) -> RescoreMatryoshkaRequest {
    RescoreMatryoshkaRequest {
        query: vec![0.5; bytes / size_of::<f32>()],
        ..Default::default()
    }
}

/// A message takes longer to pass than a dead connection may be silent, and a ping waits
/// behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_line_is_kept() {
    let pace = Pace {
        rate: 100_000,
        takes: 5_000,
    };
    // Nobody had to ask whether the node is there.
    assert_eq!(passes(pace, 2_500_000, LIMIT).await, 1);
}

/// A tunnel takes the whole message at once, so that nothing waits with the sender.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_line_behind_a_proxy_is_kept() {
    let pace = Pace {
        rate: 40_000,
        takes: 4 << 20,
    };
    passes(pace, 600_000, Duration::from_secs(12)).await;
}

/// The next part waits with the sender until the tunnel has passed on the one before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_line_behind_a_proxy_that_takes_parts_is_kept() {
    let pace = Pace {
        rate: 40_000,
        takes: 500_000,
    };
    passes(pace, 1_100_000, Duration::from_secs(25)).await;
}

/// A message of `bytes` arrives over a line with `pace`, after `least`. Returns how many
/// connections were made.
async fn passes(pace: Pace, bytes: usize, least: Duration) -> usize {
    let (_state, line) = line(Some(pace)).await;
    let mut client = NodeServiceClient::new(channel(&line));
    is_healthy(&mut client).await.unwrap();
    let begun = Instant::now();
    let answer = client.rescore_matryoshka(message(bytes)).await;
    // The node has read all of it, and has no such vectors.
    let refused = answer.unwrap_err();
    assert!(
        !matches!(refused.code(), Code::Unavailable | Code::Unknown),
        "{refused:?}"
    );
    assert!(begun.elapsed() > least, "{:?}: {refused}", begun.elapsed());
    line.connections()
}

/// A proxy has taken a large message, and dies with it. It looks like a slow line for as
/// long as a ping may wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_that_is_lost_with_a_proxy_is_waited_for_no_longer_than_the_limit() {
    let (state, line) = line(None).await;
    let limit = Duration::from_secs(10);
    let endpoint = Endpoint::from_shared(line.addr.clone()).unwrap();
    let mut client = NodeServiceClient::new(watching(endpoint, limit));
    is_healthy(&mut client).await.unwrap();
    dies(&state, &line);
    let call = client.rescore_matryoshka(message(1_000_000));
    let ended = tokio::time::timeout(limit + Duration::from_secs(5), call).await;
    ended.expect("the call waits for good").unwrap_err();
    the_next_is_answered(&mut client).await;
}
