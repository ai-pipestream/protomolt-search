//! What a peer that closes every connection in good order gets, and what it does not get again.

use std::io;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;

use h2::{server, Reason};
use hyper_util::rt::TokioIo;
use tonic::body::Body;
use tonic::codegen::http::{Request, Uri};
use tonic::codegen::{Bytes, Service};
use tonic::transport::Endpoint;

use super::Channel;

/// Takes no request on any connection. Each says so as soon as it is up.
fn leaving(dials: &Arc<AtomicUsize>) -> Channel {
    let dials = Arc::clone(dials);
    let connector = tower::service_fn(move |_: Uri| {
        let (near, far) = tokio::io::duplex(64 * 1024);
        dials.fetch_add(1, SeqCst);
        tokio::spawn(async move {
            let mut connection = server::handshake(far).await.unwrap();
            connection.abrupt_shutdown(Reason::NO_ERROR);
            while connection.accept().await.is_some() {}
            drop::<server::Connection<_, Bytes>>(connection);
        });
        std::future::ready(Ok::<_, io::Error>(TokioIo::new(near)))
    });
    Channel::over(Endpoint::from_static("http://plane.invalid"), connector)
}

/// Else the call would dial for as long as the peer lives.
#[tokio::test]
async fn a_peer_that_closes_every_connection_fails_the_call() {
    let dials = Arc::new(AtomicUsize::new(0));
    let mut channel = leaving(&dials);
    let message = http_body_util::Full::new(Bytes::from_static(&[0; 5]));
    let request = Request::post("http://plane.invalid/a/b");
    let call = channel.call(request.body(Body::new(message)).unwrap());
    let answer = tokio::time::timeout(Duration::from_secs(5), call).await;
    answer.expect("it ends").unwrap_err();
    // The request does not know whether its second try got a new connection or the old one.
    let dials = dials.load(SeqCst);
    assert!((2..=3).contains(&dials), "{dials}");
}

/// The head of such a request is all of it. The first GOAWAY of a graceful close can come
/// between the head and the end of the call, so nobody knows whether the peer has it.
#[tokio::test]
async fn a_request_without_a_body_does_not_go_out_again() {
    let dials = Arc::new(AtomicUsize::new(0));
    let mut channel = leaving(&dials);
    let request = Request::post("http://plane.invalid/a/b");
    let answer = channel.call(request.body(Body::empty()).unwrap()).await;
    answer.unwrap_err();
    assert_eq!(dials.load(SeqCst), 1);
}
