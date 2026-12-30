//! Which requests go out again after a connection had them. The peer speaks HTTP/2 by hand.

use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use h2::server::{self, SendResponse};
use h2::Reason;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};
use tokio::sync::Notify;
use tonic::codegen::http::{HeaderMap, HeaderValue, Response, Uri};
use tonic::transport::Endpoint;
use tonic::Status;

use super::dials::Seat;
use super::{is_taken, Channel, Refusal, Way};
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::RegisterNodeRequest;

/// What the peer does with a request.
#[derive(Clone, Copy)]
enum Act {
    Refuse(Reason),
    /// Says after `LATE` that it has no room.
    RefuseLate,
    /// Ends the connection without a word.
    Cut,
    /// Sends what HTTP/2 does not allow, and goes on listening.
    Garble,
    /// Answers once `Peer::answers` says so.
    Answer,
}
use Act::{Answer, Cut, Garble, Refuse, RefuseLate};

const LATE: Duration = Duration::from_millis(400);

struct Peer {
    channel: Channel,
    arrived: Arc<AtomicUsize>,
    answers: Arc<Notify>,
    /// The time limits that the requests said.
    limits: Limits,
}

type Limits = Arc<Mutex<Vec<HeaderValue>>>;

/// The peer's end of a connection, which a test can write to as well.
#[derive(Clone)]
struct Line(Arc<Mutex<DuplexStream>>);

impl AsyncRead for Line {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0.lock().unwrap()).poll_read(cx, buf)
    }
}

impl AsyncWrite for Line {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.0.lock().unwrap()).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0.lock().unwrap()).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0.lock().unwrap()).poll_shutdown(cx)
    }
}

/// Does what `acts` says with one request after the other.
fn peer(acts: &'static [Act]) -> Peer {
    let arrived = Arc::new(AtomicUsize::new(0));
    let answers = Arc::new(Notify::new());
    let (arrives, may_answer) = (Arc::clone(&arrived), Arc::clone(&answers));
    let limits = Limits::default();
    let said = Arc::clone(&limits);
    let connector = tower::service_fn(move |_: Uri| {
        let (near, far) = tokio::io::duplex(64 * 1024);
        let mut line = Line(Arc::new(Mutex::new(far)));
        let (arrives, may_answer) = (Arc::clone(&arrives), Arc::clone(&may_answer));
        let said = Arc::clone(&said);
        tokio::spawn(async move {
            let mut connection = server::handshake(line.clone()).await.unwrap();
            while let Some(request) = connection.accept().await {
                let (request, mut response) = request.unwrap();
                let limit = request.headers().get("grpc-timeout");
                said.lock().unwrap().extend(limit.cloned());
                match acts[arrives.fetch_add(1, SeqCst)] {
                    Refuse(reason) => response.send_reset(reason),
                    RefuseLate => {
                        tokio::time::sleep(LATE).await;
                        response.send_reset(Reason::REFUSED_STREAM);
                    }
                    Cut => return,
                    Garble => {
                        drop(connection);
                        // One byte of a body, for no request.
                        line.write_all(&[0, 0, 1, 0, 0, 0, 0, 0, 0, 0])
                            .await
                            .unwrap();
                        return std::future::pending().await;
                    }
                    Answer => {
                        let may_answer = Arc::clone(&may_answer);
                        tokio::spawn(async move {
                            may_answer.notified().await;
                            answer(response);
                        });
                    }
                }
            }
        });
        std::future::ready(Ok::<_, io::Error>(TokioIo::new(near)))
    });
    let endpoint = Endpoint::from_static("http://plane.invalid");
    let channel = Channel::over(endpoint, connector);
    Peer {
        channel,
        arrived,
        answers,
        limits,
    }
}

/// An empty message, and that all is well.
fn answer(mut response: SendResponse<bytes::Bytes>) {
    let head = Response::builder().header("content-type", "application/grpc");
    let mut stream = response
        .send_response(head.body(()).unwrap(), false)
        .unwrap();
    stream.send_data(vec![0; 5].into(), false).unwrap();
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from_static("0"));
    stream.send_trailers(trailers).unwrap();
}

impl Peer {
    fn call(&self) -> tokio::task::JoinHandle<Result<(), Status>> {
        let mut client = ClusterControlClient::new(self.channel.clone());
        let request = RegisterNodeRequest {
            node_id: "a".into(),
            ..Default::default()
        };
        tokio::spawn(async move { client.register_node(request).await.map(drop) })
    }

    fn arrived(&self) -> usize {
        self.arrived.load(SeqCst)
    }
}

#[tokio::test]
async fn a_request_that_the_peer_has_no_room_for_goes_out_once_more() {
    let peer = peer(&[Refuse(Reason::REFUSED_STREAM), Answer]);
    let call = peer.call();
    let arrive = async {
        while peer.arrived() < 2 {
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), arrive)
        .await
        .expect("it arrives twice");
    // It is with a connection now, so a new call is the only one that waits for a dial.
    let (_next, past) = Seat::among(Arc::clone(&peer.channel.dials));
    assert_eq!((past, peer.channel.dials.last()), (1, 1));
    peer.answers.notify_one();
    call.await.unwrap().unwrap();
}

/// A peer that stays full gets no endless row of the same request.
#[tokio::test]
async fn a_peer_that_has_no_room_twice_fails_the_call() {
    let peer = peer(&[Refuse(Reason::REFUSED_STREAM); 3]);
    peer.call().await.unwrap().unwrap_err();
    assert_eq!(peer.arrived(), 2);
}

/// The peer may have begun with these.
#[tokio::test]
async fn a_request_that_ends_in_any_other_way_does_not_go_out_again() {
    for acts in [
        &[Answer, Refuse(Reason::INTERNAL_ERROR), Answer],
        &[Answer, Refuse(Reason::NO_ERROR), Answer],
        &[Answer, Cut, Answer],
        &[Answer, Garble, Answer],
    ] {
        let peer = peer(acts);
        peer.answers.notify_one();
        peer.call().await.unwrap().unwrap();
        peer.answers.notify_one();
        let error = peer.call().await.unwrap().unwrap_err();
        assert_eq!(peer.arrived(), 2, "{error}");
    }
}

/// Only what the peer says itself, or a connection that has asked for nothing of the body.
#[test]
fn a_request_is_not_taken_only_if_somebody_can_know_it() {
    use Refusal::{Dropped, Goodbye, NoRoom};
    use Way::{Accepted, Out, Waiting};

    let not_taken = |way| {
        [None, Some(Goodbye), Some(NoRoom), Some(Dropped)]
            .map(|refusal| !is_taken(way, refusal.as_ref()))
    };
    assert_eq!(not_taken(Waiting), [true; 4]);
    assert_eq!(not_taken(Accepted), [false, true, true, true]);
    assert_eq!(not_taken(Out), [false, true, true, false]);
}

/// Each try has what the ones before it have left, and the peer hears that.
#[tokio::test(start_paused = true)]
async fn all_tries_together_have_the_time_limit_of_the_call() {
    let peer = peer(&[RefuseLate, RefuseLate]);
    let mut client = ClusterControlClient::new(peer.channel.clone());
    let mut request = tonic::Request::new(RegisterNodeRequest::default());
    let limit = LATE + LATE / 4;
    request.set_timeout(limit);
    let begun = tokio::time::Instant::now();
    client.register_node(request).await.unwrap_err();
    // Timers go by whole milliseconds.
    let took = begun.elapsed().as_millis();
    assert!((500..505).contains(&took), "{took} ms");
    let said = peer
        .limits
        .lock()
        .unwrap()
        .iter()
        .map(|limit| {
            let limit = crate::relay::parsed_timeout(limit.to_str().unwrap());
            limit.unwrap().as_millis()
        })
        .collect::<Vec<_>>();
    assert_eq!(said[0], limit.as_millis());
    assert!((95..=100).contains(&said[1]) && said.len() == 2, "{said:?}");
}
