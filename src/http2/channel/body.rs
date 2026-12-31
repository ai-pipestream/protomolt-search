//! The body of a request, which knows how far the request has come and can go out again.

use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use http_body::{Frame, SizeHint};
use tokio::sync::oneshot;
use tonic::body::Body;
use tonic::codegen::Bytes;
use tonic::Status;

use super::dials::Seat;

/// How far a request has come.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Way {
    /// No connection has looked at it.
    Waiting,
    /// A connection has it, and has taken nothing of its body. So the peer has its head at the
    /// most, and no message.
    Accepted,
    /// The start of its body has gone out, or all of it.
    Out,
}

/// A request that a connection has dropped, as it was before.
pub(super) struct Back {
    /// The last dial that had begun by then.
    pub(super) dial: u64,
    pub(super) way: Way,
    pub(super) body: Body,
}

/// A connection looks at the body when it takes the request, and nobody before.
pub(super) struct Tracked {
    body: Body,
    seat: Arc<Seat>,
    /// `Body::new` asks for the end once, before anybody has the request.
    is_new: AtomicBool,
    taken: Taken,
    back: Option<oneshot::Sender<Back>>,
}

/// What a connection has taken of a body.
enum Taken {
    Nothing,
    /// All of a request with one message, and the start of a stream of them.
    One(Bytes),
    /// More than is kept here.
    Lost,
}

impl Tracked {
    /// Goes `back` once a connection has dropped it, unless too much of it is gone.
    pub(super) fn new(body: Body, seat: Arc<Seat>, back: oneshot::Sender<Back>) -> Self {
        Self {
            body,
            seat,
            is_new: AtomicBool::new(true),
            taken: Taken::Nothing,
            back: Some(back),
        }
    }
}

impl http_body::Body for Tracked {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        self.seat.leave();
        let frame = ready!(Pin::new(&mut self.body).poll_frame(cx));
        match &frame {
            // One that has ended must not be asked again.
            None => self.body = Body::empty(),
            Some(frame) => {
                let data = frame.as_ref().ok().and_then(Frame::data_ref);
                self.taken = match (&self.taken, data) {
                    (Taken::Nothing, Some(data)) => Taken::One(data.clone()),
                    _ => Taken::Lost,
                };
            }
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        if !self.is_new.swap(false, SeqCst) {
            self.seat.leave();
        }
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.seat.leave();
        self.body.size_hint()
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        let Some(back) = self.back.take() else { return };
        let rest = std::mem::replace(&mut self.body, Body::empty());
        let (way, body) = match std::mem::replace(&mut self.taken, Taken::Lost) {
            Taken::Nothing if !self.seat.is_left() => (Way::Waiting, rest),
            Taken::Nothing => (Way::Accepted, rest),
            Taken::One(first) => {
                let first = Some(first);
                (Way::Out, Body::new(Again { first, rest }))
            }
            Taken::Lost => return,
        };
        // A failed dial drops the requests before the next one begins.
        let dial = self.seat.dials.last();
        // Nobody takes back the request of a call that has ended.
        let _ = back.send(Back { dial, way, body });
    }
}

/// A body whose first frame was taken once already.
struct Again {
    first: Option<Bytes>,
    rest: Body,
}

impl http_body::Body for Again {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        match self.first.take() {
            Some(first) => Poll::Ready(Some(Ok(Frame::data(first)))),
            None => Pin::new(&mut self.rest).poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        self.first.is_none() && self.rest.is_end_stream()
    }
}

#[cfg(test)]
#[path = "body_tests.rs"]
mod tests;
