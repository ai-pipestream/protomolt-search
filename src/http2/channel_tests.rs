//! What the calls of a channel see of its dials, which end here as each test says.

use std::collections::VecDeque;
use std::future::{poll_fn, Future};
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use hyper_util::rt::TokioIo;
use tokio::io::DuplexStream;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::body::Body;
use tonic::codegen::http::Request;
use tonic::transport::{Endpoint, Server, Uri};
use tonic::{Code, Status};
use tower::ServiceExt;

use super::Channel;
use crate::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::{NodeCapacity, RegisterNodeRequest};

/// How long a dial takes that gets no answer.
const LIMIT: Duration = Duration::from_secs(20);

#[derive(Clone, Copy)]
enum Dial {
    Silent,
    Answered,
}
use Dial::{Answered, Silent};

/// A control plane that answers a call while `answers` is true.
struct Peer {
    channel: Channel,
    dials: Arc<AtomicUsize>,
    answers: watch::Sender<bool>,
    /// The process asks its clients to leave. The calls that it has are answered.
    leaves: Option<oneshot::Sender<()>>,
}

/// A peer whose dials end as in `script`. All after it are answered.
fn peer(script: impl IntoIterator<Item = Dial>) -> Peer {
    let (answers, gate) = watch::channel(true);
    let slowly = tower::layer::layer_fn(move |service| {
        let gate = gate.clone();
        ServiceExt::<Request<Body>>::map_future(service, move |answer| {
            let mut gate = gate.clone();
            async move {
                gate.wait_for(|open| *open).await.unwrap();
                answer.await
            }
        })
    });
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let plane = ClusterControlService::new(plane).into_server(1 << 20);
    let (opened, pipes) = mpsc::unbounded_channel::<io::Result<DuplexStream>>();
    let (leaves, left) = oneshot::channel();
    let server = Server::builder().layer(slowly).add_service(plane);
    let pipes = UnboundedReceiverStream::new(pipes);
    tokio::spawn(server.serve_with_incoming_shutdown(pipes, async {
        if left.await.is_err() {
            std::future::pending().await
        }
    }));

    let dials = Arc::new(AtomicUsize::new(0));
    let begun = Arc::clone(&dials);
    let script = Mutex::new(script.into_iter().collect::<VecDeque<_>>());
    let connector = tower::service_fn(move |_: Uri| {
        begun.fetch_add(1, Ordering::SeqCst);
        let dial = script.lock().unwrap().pop_front().unwrap_or(Answered);
        let gives_up = Instant::now() + LIMIT;
        let opened = opened.clone();
        async move {
            if let Silent = dial {
                tokio::time::sleep_until(gives_up).await;
                return Err(io::Error::new(io::ErrorKind::TimedOut, "said nothing"));
            }
            let (near, far) = tokio::io::duplex(64 * 1024);
            opened.send(Ok(far)).unwrap();
            Ok(TokioIo::new(near))
        }
    });
    let endpoint = Endpoint::from_static("http://plane.invalid");
    Peer {
        channel: Channel::over(endpoint, connector),
        dials,
        answers,
        leaves: Some(leaves),
    }
}

impl Peer {
    /// Registers a node, which the plane refuses unless all of the request arrives.
    fn call(&self) -> tokio::task::JoinHandle<Result<(), Status>> {
        tokio::spawn(self.registration())
    }

    /// The call, which begins once somebody asks for its answer.
    fn registration(&self) -> impl Future<Output = Result<(), Status>> {
        let mut client = ClusterControlClient::new(self.channel.clone());
        let request = RegisterNodeRequest {
            node_id: "a".into(),
            addr: "http://a.invalid".into(),
            capacity: Some(NodeCapacity {
                disk_bytes: 1_000,
                failure_domain: "rack-a".into(),
                ..Default::default()
            }),
            lease_ms: 60_000,
            ..Default::default()
        };
        async move { client.register_node(request).await.map(drop) }
    }

    fn dials(&self) -> usize {
        self.dials.load(Ordering::SeqCst)
    }
}

fn assert_gave_up(answer: Result<(), Status>) {
    let why = answer.unwrap_err();
    assert_eq!(why.code(), Code::Unavailable, "{why}");
    assert!(!why.message().is_empty());
}

#[tokio::test(start_paused = true)]
async fn all_calls_that_wait_for_a_dial_end_with_it() {
    let peer = peer([Silent; 20]);
    let begun = Instant::now();
    let at_once: Vec<_> = (0..5).map(|_| peer.call()).collect();
    tokio::time::sleep(LIMIT / 2).await;
    let later: Vec<_> = (0..5).map(|_| peer.call()).collect();
    for call in at_once.into_iter().chain(later) {
        assert_gave_up(call.await.unwrap());
        assert_eq!(begun.elapsed().as_secs(), LIMIT.as_secs());
    }
    // tonic begins the second one before the other calls hear of the first.
    assert!(peer.dials() <= 2, "{} dials", peer.dials());
}

/// The dial that is left over when all calls have ended is not driven by anybody, so it is
/// too old for any later call.
#[tokio::test(start_paused = true)]
async fn a_call_after_a_failure_gets_a_dial_of_its_own() {
    let peer = peer([Silent, Silent]);
    for call in [peer.call(), peer.call()] {
        assert_gave_up(call.await.unwrap());
    }
    tokio::time::sleep(10 * LIMIT).await;
    peer.call().await.unwrap().unwrap();
    assert_eq!(peer.dials(), 3);
}

#[tokio::test(start_paused = true)]
async fn a_call_does_not_inherit_the_dial_of_one_that_was_given_up() {
    let peer = peer([Silent]);
    let given_up = peer.call();
    tokio::time::sleep(LIMIT / 4).await;
    given_up.abort();
    tokio::time::sleep(10 * LIMIT).await;
    let begun = Instant::now();
    peer.call().await.unwrap().unwrap();
    assert_eq!((peer.dials(), begun.elapsed().as_secs()), (2, 0));
}

/// Its caller may look at the error late. A call that is made in between begins after the
/// failure, too.
#[tokio::test(start_paused = true)]
async fn a_failure_is_as_old_as_its_dial() {
    let peer = peer([Silent]);
    let mut first = Box::pin(peer.registration());
    let mut next = Box::pin(peer.registration());
    assert!(poll_fn(|cx| Poll::Ready(first.as_mut().poll(cx).is_pending())).await);
    tokio::time::sleep(2 * LIMIT).await;
    assert!(poll_fn(|cx| Poll::Ready(next.as_mut().poll(cx).is_pending())).await);
    assert_gave_up(first.await);
    next.await.unwrap();
    assert_eq!(peer.dials(), 2);
}

/// It waits for its own dial once, however many fail.
#[tokio::test(start_paused = true)]
async fn a_call_that_inherits_a_dial_ends_with_the_next() {
    let peer = peer([Silent; 20]);
    let given_up = peer.call();
    tokio::time::sleep(LIMIT / 4).await;
    given_up.abort();
    tokio::time::sleep(LIMIT / 4).await;
    let begun = Instant::now();
    assert_gave_up(peer.call().await.unwrap());
    let longest = LIMIT / 2 + LIMIT;
    assert_eq!(begun.elapsed().as_secs(), longest.as_secs());
    assert_eq!(peer.dials(), 2);
}

/// A process that is about to stop answers what it has, while its clients dial anew.
#[tokio::test(start_paused = true)]
async fn a_failed_dial_leaves_the_calls_of_an_open_connection_alone() {
    let mut peer = peer([Answered, Silent, Silent]);
    peer.call().await.unwrap().unwrap();
    peer.answers.send_replace(false);
    let on_the_way = peer.call();
    tokio::time::sleep(LIMIT / 4).await;
    peer.leaves.take().unwrap().send(()).unwrap();
    tokio::time::sleep(LIMIT / 4).await;
    // hyper finds out with the next call that this connection takes no more.
    peer.call().await.unwrap().unwrap_err();
    assert_eq!(peer.dials(), 1);
    for call in [peer.call(), peer.call()] {
        assert_gave_up(call.await.unwrap());
    }
    assert!(peer.dials() >= 2 && !on_the_way.is_finished());
    peer.answers.send_replace(true);
    on_the_way.await.unwrap().unwrap();
}
