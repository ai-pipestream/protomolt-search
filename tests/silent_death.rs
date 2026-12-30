//! An open connection that dies without a word: whoever has it notices and dials again. One
//! that is slow, or cut off for a while, is kept.

use std::time::{Duration, Instant};

use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::start_empty_node;
use pipestream_search::http2::watching;
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{ClusterHealthRequest, HealthRequest, RescoreMatryoshkaRequest};
use tokio::sync::watch;
use tonic::transport::{Channel, Endpoint};
use tonic::Code;

#[path = "common/line.rs"]
mod line;
use line::{Line, State};
#[path = "silent_death/callers.rs"]
mod callers;

/// How long a connection may be silent before it is given up in any case.
const LIMIT: Duration = Duration::from_secs(20);
/// Less than that: a dead connection is told by another one that is well.
const SOON: Duration = Duration::from_secs(12);

fn channel(line: &Line) -> Channel {
    watching(Endpoint::from_shared(line.addr.clone()).unwrap(), LIMIT)
}

async fn node() -> String {
    start_empty_node(NodeConfig::default()).await.0
}

async fn line(rate: Option<usize>) -> (watch::Sender<State>, Line) {
    let (state, seen) = watch::channel(State::default());
    (state, Line::to(&node().await, rate, seen).await)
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

/// A message takes longer to pass than a dead connection may be silent, and a ping waits
/// behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_line_is_kept() {
    let (_state, line) = line(Some(100_000)).await;
    let mut client = NodeServiceClient::new(channel(&line));
    is_healthy(&mut client).await.unwrap();
    let large = RescoreMatryoshkaRequest {
        query: vec![0.5; 625_000],
        ..Default::default()
    };
    let begun = Instant::now();
    let answer = client.rescore_matryoshka(large).await;
    // The node has read all of it, and has no such vectors.
    let refused = answer.unwrap_err();
    assert!(
        !matches!(refused.code(), Code::Unavailable | Code::Unknown),
        "{refused:?}"
    );
    assert!(begun.elapsed() > LIMIT, "{:?}: {refused}", begun.elapsed());
    assert_eq!(line.connections(), 1);
}
