//! What the calls of a channel see of its dials, which end here as each test says.

use std::collections::VecDeque;
use std::future::{poll_fn, Future};
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use hyper_util::rt::TokioIo;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{watch, Notify};
use tokio::time::Instant;
use tokio_stream::StreamExt as _;
use tonic::body::Body;
use tonic::codegen::http::Request;
use tonic::transport::{Endpoint, Server, Uri};
use tonic::{Code, Status};
use tower::{Service, ServiceExt};

use super::dials::{Dials, Seat};
use super::Channel;
use crate::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::{NodeCapacity, RegisterNodeRequest};

/// How long a dial takes that gets no answer.
const LIMIT: Duration = Duration::from_secs(20);

/// How many calls a connection takes at once.
const ROOM: u32 = 100;

#[derive(Clone, Copy)]
enum Dial {
    Silent,
    /// The peer answers after half of the limit.
    Slow,
    Answered,
}
use Dial::{Answered, Silent, Slow};

/// A control plane that answers a call while `answers` is true.
struct Peer {
    channel: Channel,
    dials: Arc<AtomicUsize>,
    /// The requests that the plane has taken.
    arrived: Arc<AtomicUsize>,
    /// Cuts the connections that are open.
    cut: Arc<Notify>,
    answers: watch::Sender<bool>,
    /// The process asks its clients to leave. The calls that it has are answered, and
    /// another process takes its place.
    leaves: Arc<Notify>,
}

/// A peer whose dials end as in `script`. All after it are answered.
fn peer(script: impl IntoIterator<Item = Dial>) -> Peer {
    let (answers, gate) = watch::channel(true);
    let arrived = Arc::new(AtomicUsize::new(0));
    let arrives = Arc::clone(&arrived);
    let slowly = tower::layer::layer_fn(move |service| {
        let (gate, arrives) = (gate.clone(), Arc::clone(&arrives));
        ServiceExt::<Request<Body>>::map_future(service, move |answer| {
            arrives.fetch_add(1, Ordering::SeqCst);
            let mut gate = gate.clone();
            async move {
                gate.wait_for(|open| *open).await.unwrap();
                answer.await
            }
        })
    });
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let plane = ClusterControlService::new(plane).into_server(1 << 20);
    let server = Server::builder().max_concurrent_streams(ROOM);
    let server = server.layer(slowly).add_service(plane);
    let leaves = Arc::new(Notify::new());
    let left = Arc::clone(&leaves);

    let dials = Arc::new(AtomicUsize::new(0));
    let begun = Arc::clone(&dials);
    let cut = Arc::new(Notify::new());
    let cuts = Arc::clone(&cut);
    let script = Mutex::new(script.into_iter().collect::<VecDeque<_>>());
    let connector = tower::service_fn(move |_: Uri| {
        begun.fetch_add(1, Ordering::SeqCst);
        let dial = script.lock().unwrap().pop_front().unwrap_or(Answered);
        let begun = Instant::now();
        let (server, cuts) = (server.clone(), Arc::clone(&cuts));
        let left = Arc::clone(&left);
        async move {
            if let Silent = dial {
                tokio::time::sleep_until(begun + LIMIT).await;
                return Err(io::Error::new(io::ErrorKind::TimedOut, "said nothing"));
            }
            if let Slow = dial {
                tokio::time::sleep_until(begun + LIMIT / 2).await;
            }
            let (near, mut middle) = tokio::io::duplex(64 * 1024);
            let (mut other, far) = tokio::io::duplex(64 * 1024);
            let pipes = tokio_stream::once(Ok::<_, io::Error>(far)).chain(tokio_stream::pending());
            tokio::spawn(async move {
                let left = left.notified();
                server.serve_with_incoming_shutdown(pipes, left).await
            });
            tokio::spawn(async move {
                tokio::select! {
                    _ = tokio::io::copy_bidirectional(&mut middle, &mut other) => {}
                    () = cuts.notified() => {}
                }
            });
            Ok(TokioIo::new(near))
        }
    });
    let endpoint = Endpoint::from_static("http://plane.invalid");
    Peer {
        channel: Channel::over(endpoint, connector),
        dials,
        arrived,
        cut,
        answers,
        leaves,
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

    fn arrived(&self) -> usize {
        self.arrived.load(Ordering::SeqCst)
    }

    fn dials(&self) -> usize {
        self.dials.load(Ordering::SeqCst)
    }
}

fn assert_gave_up(answer: Result<(), Status>) {
    let why = answer.unwrap_err();
    assert_eq!(why.code(), Code::Unavailable, "{why}");
    // Each caller learns the cause, not only the one whose request came back.
    assert!(why.to_string().contains("said nothing"), "{why}");
    assert!(crate::http2::was_never_taken(&why), "{why:?}");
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

/// Nobody drove that dial for a while, so its peer had less time than the limit. The call
/// waits for a dial of its own once, however many fail.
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

/// Each of them begins where the one before has left off.
#[tokio::test(start_paused = true)]
async fn calls_that_wait_less_than_a_dial_takes_reach_the_peer() {
    let peer = peer([Slow]);
    let limit = Duration::from_secs(3);
    let mut given_up = 0;
    while tokio::time::timeout(limit, peer.registration())
        .await
        .is_err()
    {
        given_up += 1;
        assert!(given_up < 10, "no call reaches the peer");
    }
    assert_eq!((given_up, peer.dials(), peer.arrived()), (3, 1, 1));
}

/// As above, but the first dial fails, and a call of its own begins the slow one.
#[tokio::test(start_paused = true)]
async fn a_dial_that_a_call_begins_once_more_goes_on_too() {
    let peer = peer([Silent, Slow]);
    let given_up = peer.call();
    tokio::time::sleep(LIMIT / 2).await;
    given_up.abort();
    given_up.await.unwrap_err();
    let limit = LIMIT / 2 + LIMIT / 4;
    let short = tokio::time::timeout(limit, peer.registration()).await;
    assert!(short.is_err() && peer.dials() == 2);
    peer.call().await.unwrap().unwrap();
    assert_eq!((peer.dials(), peer.arrived()), (2, 1));
}

/// A process that is about to stop answers what it has, while its clients dial anew.
#[tokio::test(start_paused = true)]
async fn a_failed_dial_leaves_the_calls_of_an_open_connection_alone() {
    let peer = peer([Answered, Silent, Silent]);
    peer.call().await.unwrap().unwrap();
    peer.answers.send_replace(false);
    let on_the_way = peer.call();
    tokio::time::sleep(LIMIT / 4).await;
    peer.leaves.notify_waiters();
    tokio::time::sleep(LIMIT / 4).await;
    for call in [peer.call(), peer.call()] {
        assert_gave_up(call.await.unwrap());
    }
    assert!(peer.dials() >= 2 && !on_the_way.is_finished());
    peer.answers.send_replace(true);
    on_the_way.await.unwrap().unwrap();
}

/// tonic has room for 1,024 calls that wait for a dial. The others wait before that.
#[tokio::test(start_paused = true)]
async fn calls_that_find_no_room_end_with_the_others() {
    let peer = peer([Silent; 20]);
    let begun = Instant::now();
    let calls: Vec<_> = (0..3_000).map(|_| peer.call()).collect();
    for call in calls {
        assert_gave_up(call.await.unwrap());
    }
    assert_eq!(begun.elapsed().as_secs(), LIMIT.as_secs());
    assert!(peer.dials() <= 2, "{} dials", peer.dials());
}

/// tonic begins the next dial for a call that is about to end. The next calls can rely on
/// it, because there is always one of them that waits for it.
#[tokio::test(start_paused = true)]
async fn callers_that_keep_asking_wait_for_one_dial_each_time() {
    let peer = Arc::new(peer([Silent; 40]));
    let callers: Vec<_> = (0..4)
        .map(|_| {
            let peer = Arc::clone(&peer);
            tokio::spawn(async move {
                for _ in 0..10 {
                    let begun = Instant::now();
                    assert_gave_up(peer.registration().await);
                    let took = begun.elapsed();
                    assert!(took <= LIMIT + Duration::from_millis(10), "{took:?}");
                }
            })
        })
        .collect();
    for caller in callers {
        caller.await.unwrap();
    }
}

/// tonic would wait for the dial that is left over from the last failure first.
#[tokio::test(start_paused = true)]
async fn callers_that_come_back_later_wait_for_one_dial_too() {
    let peer = peer([Silent; 40]);
    for _ in 0..5 {
        let begun = Instant::now();
        let calls: Vec<_> = (0..4).map(|_| peer.call()).collect();
        for call in calls {
            assert_gave_up(call.await.unwrap());
        }
        assert_eq!(begun.elapsed().as_secs(), LIMIT.as_secs());
        tokio::time::sleep(LIMIT / 4).await;
    }
}

/// The next call finds that out, before it has gone out. It dials again, and no other
/// call hears of an error.
#[tokio::test(start_paused = true)]
async fn a_call_that_finds_the_connection_closing_dials() {
    let peer = peer([]);
    peer.call().await.unwrap().unwrap();
    peer.leaves.notify_waiters();
    tokio::time::sleep(LIMIT).await;
    peer.call().await.unwrap().unwrap();
    assert_eq!((peer.dials(), peer.arrived()), (2, 2));
    assert_eq!(peer.channel.dials.failed.borrow().dial, 0);
}

/// Such a call may have waited for the dial of that connection too. The dial was a good one, so
/// the call must not end as if it had failed. Some of the requests are with the connection
/// already, but the peer says that it has not taken them.
#[tokio::test(start_paused = true)]
async fn calls_that_a_closing_connection_has_no_room_for_dial_as_well() {
    for waiting in [1, 200] {
        let peer = peer([Slow]);
        peer.answers.send_replace(false);
        let all = ROOM as usize + waiting;
        let calls: Vec<_> = (0..all).map(|_| peer.call()).collect();
        tokio::time::sleep(LIMIT * 3 / 4).await;
        assert_eq!((peer.dials(), peer.arrived()), (1, ROOM as usize));
        peer.leaves.notify_waiters();
        tokio::time::sleep(LIMIT / 4).await;
        peer.answers.send_replace(true);
        for call in calls {
            call.await.unwrap().unwrap();
        }
        assert_eq!((peer.dials(), peer.arrived()), (2, all));
    }
}

/// The peer may have done what it asks for. Only its caller can know if once more is right.
#[tokio::test(start_paused = true)]
async fn a_call_that_has_gone_out_is_not_sent_again() {
    let peer = peer([]);
    peer.answers.send_replace(false);
    let call = peer.call();
    tokio::time::sleep(LIMIT / 4).await;
    assert_eq!(peer.arrived(), 1);
    peer.cut.notify_waiters();
    peer.answers.send_replace(true);
    let why = call.await.unwrap().unwrap_err();
    assert_eq!((peer.dials(), peer.arrived()), (1, 1));
    assert!(!crate::http2::was_never_taken(&why), "{why:?}");
}

/// Whether the stream of a dial to `address` fails when its last call leaves, after the peer
/// has said `words`. The dial is for this call if the one before is not over yet, as `is_wanted`
/// says, else it is for a call that ended with that one.
async fn ends_when_left(address: &'static str, is_wanted: bool, words: &[u8]) -> bool {
    let dials = Arc::new(Dials::new());
    let (near, mut far) = tokio::io::duplex(64);
    let mut near = Some(near);
    let mut connector = dials.counting(tower::service_fn(move |_: Uri| {
        let near = near.take().map(TokioIo::new);
        std::future::ready(near.ok_or(io::Error::other("only one")))
    }));
    let (waiting, _) = Seat::among(Arc::clone(&dials));
    let before = is_wanted.then_some(dials.begin());
    let mut stream = TokioIo::new(connector.call(Uri::from_static(address)).await.unwrap());
    drop(before);
    far.write_all(words).await.unwrap();
    let mut heard = Vec::new();
    let open = tokio::time::timeout(LIMIT, stream.read_to_end(&mut heard)).await;
    open.expect_err("the peer keeps the stream open");
    assert_eq!(heard, words);
    waiting.leave();
    let left = tokio::time::timeout(LIMIT, stream.read_to_end(&mut heard)).await;
    left.is_ok_and(|read| read.is_err())
}

/// Over TLS, a connection is not up before the peer has said something. Without, a call
/// can be on it already.
#[tokio::test(start_paused = true)]
async fn a_handshake_that_no_call_came_for_is_given_up() {
    assert!(ends_when_left("https://plane.invalid", false, b"").await);
    assert!(!ends_when_left("https://plane.invalid", true, b"").await);
    assert!(!ends_when_left("https://plane.invalid", false, b"hello").await);
    assert!(!ends_when_left("http://plane.invalid", false, b"").await);
}

/// tonic can begin a dial for a call that leaves in the same moment. Nobody drives it until
/// the next call comes, which can join it and must not end with it.
#[test]
fn a_dial_that_began_as_its_call_left_ends_no_later_call() {
    let dials = Arc::new(Dials::new());
    let (first, before) = Seat::among(Arc::clone(&dials));
    first.leave();
    let _dial = dials.begin();
    let (_next, past) = Seat::among(Arc::clone(&dials));
    assert_eq!((before, past, dials.last()), (0, 1, 1));
}
