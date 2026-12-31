//! What comes back of a request that a connection has dropped.

use std::sync::Arc;

use http_body_util::{BodyExt, StreamBody};
use tokio::sync::oneshot;

use super::super::dials::{Dials, Seat};
use super::*;

/// The way of a request with the messages `a` and `b`, and the messages that come back, once a
/// connection has asked for `asked` of them.
async fn back_after(asked: usize) -> Option<(Way, Bytes)> {
    let messages = ["a", "b"].map(|text| Ok::<_, Status>(Frame::data(Bytes::from(text))));
    let body = Body::new(StreamBody::new(tokio_stream::iter(messages)));
    let (seat, _) = Seat::among(Arc::new(Dials::new()));
    let (back, mut comes_back) = oneshot::channel();
    let mut tracked = Tracked::new(body, Arc::new(seat), back);
    for _ in 0..asked {
        tracked.frame().await;
    }
    drop(tracked);
    let Back { way, body, .. } = comes_back.try_recv().ok()?;
    Some((way, body.collect().await.unwrap().to_bytes()))
}

/// A stream of messages is not kept, so one that is on its way cannot begin again.
#[tokio::test]
async fn a_request_comes_back_whole_or_not_at_all() {
    let whole = Bytes::from("ab");
    assert_eq!(back_after(0).await, Some((Way::Waiting, whole.clone())));
    assert_eq!(back_after(1).await, Some((Way::Out, whole)));
    assert_eq!(back_after(2).await, None);
    assert_eq!(back_after(3).await, None);
}

/// Most requests are one message, which the connection takes to the end.
#[tokio::test]
async fn a_request_with_one_message_comes_back_after_its_end() {
    let body = Body::new(http_body_util::Full::new(Bytes::from("a")));
    let (seat, _) = Seat::among(Arc::new(Dials::new()));
    let (back, comes_back) = oneshot::channel();
    let mut tracked = Tracked::new(body, Arc::new(seat), back);
    while tracked.frame().await.is_some() {}
    drop(tracked);
    let back = comes_back.await.unwrap();
    assert_eq!(back.way, Way::Out);
    assert_eq!(back.body.collect().await.unwrap().to_bytes(), "a");
}
