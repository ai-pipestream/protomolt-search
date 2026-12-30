//! Which requests go out again after a connection had them. The peer speaks HTTP/2 by hand.

use std::io;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use h2::server::{self, SendResponse};
use h2::Reason;
use hyper_util::rt::TokioIo;
use tokio::sync::Notify;
use tonic::codegen::http::{HeaderMap, HeaderValue, Response, Uri};
use tonic::transport::Endpoint;
use tonic::Status;

use super::dials::Seat;
use super::Channel;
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
    /// Answers once `Peer::answers` says so.
    Answer,
}
use Act::{Answer, Cut, Refuse, RefuseLate};

const LATE: Duration = Duration::from_millis(400);

struct Peer {
    channel: Channel,
    arrived: Arc<AtomicUsize>,
    answers: Arc<Notify>,
    /// The time limits that the requests said.
    limits: Limits,
}

type Limits = Arc<Mutex<Vec<HeaderValue>>>;

/// Does what `acts` says with one request after the other. A request sends no more than `window`
/// bytes of its body before the peer asks for more, which it never does.
fn peer(window: u32, acts: &'static [Act]) -> Peer {
    let arrived = Arc::new(AtomicUsize::new(0));
    let answers = Arc::new(Notify::new());
    let (arrives, may_answer) = (Arc::clone(&arrived), Arc::clone(&answers));
    let limits = Limits::default();
    let said = Arc::clone(&limits);
    let connector = tower::service_fn(move |_: Uri| {
        let (near, far) = tokio::io::duplex(64 * 1024);
        let (arrives, may_answer) = (Arc::clone(&arrives), Arc::clone(&may_answer));
        let said = Arc::clone(&said);
        tokio::spawn(async move {
            let mut settings = server::Builder::new();
            settings.initial_window_size(window);
            let mut connection = settings.handshake::<_, bytes::Bytes>(far).await.unwrap();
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

const WINDOW: u32 = 64 * 1024 - 1;

#[tokio::test]
async fn a_request_that_the_peer_has_no_room_for_goes_out_once_more() {
    let peer = peer(WINDOW, &[Refuse(Reason::REFUSED_STREAM), Answer]);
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
    let peer = peer(WINDOW, &[Refuse(Reason::REFUSED_STREAM); 3]);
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
    ] {
        for window in [WINDOW, 0] {
            let peer = peer(window, acts);
            peer.answers.notify_one();
            // It learns the window. Without one, the next request sends nothing of its body.
            peer.call().await.unwrap().unwrap();
            peer.answers.notify_one();
            let error = peer.call().await.unwrap().unwrap_err();
            assert_eq!(peer.arrived(), 2, "{error}");
        }
    }
}

/// Each try has what the ones before it have left, and the peer hears that.
#[tokio::test(start_paused = true)]
async fn all_tries_together_have_the_time_limit_of_the_call() {
    let peer = peer(WINDOW, &[RefuseLate, RefuseLate]);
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
