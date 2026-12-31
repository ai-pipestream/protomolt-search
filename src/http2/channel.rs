//! A channel whose waiting calls end together when a dial has failed.

use std::error::Error;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use http_body::Body as _;
use hyper::rt;
use tokio::sync::oneshot;
use tokio::time::Instant;
use tonic::body::Body;
use tonic::codegen::http::{request::Parts, Request, Response, Uri};
use tonic::codegen::{BoxFuture, Service, StdError};
use tonic::transport::{self, Endpoint};
use tonic::{ConnectError, Status};

use super::tcp::Within;
use crate::write_calls::Writer;

mod body;
mod dials;
use body::{Back, Tracked, Way};
use dials::{Dials, Failed, Seat};

/// The header with the time limit of a call.
const TIME_LIMIT: &str = "grpc-timeout";

/// A channel to one peer, as tonic's own, but a dial that fails ends every call that
/// waits for it.
///
/// tonic gives the error of a dial to one of the waiting calls. The next one dials again
/// and waits as long, and so on: with a peer that answers nothing, the tenth call waits ten
/// times the limit of a dial. A call that is made after the failure dials again here too.
///
/// tonic begins that dial for a call that is about to end with the failure. If no other call
/// comes before all have ended, it is given up, and the next call begins its own at once.
///
/// A dial that a call has begun goes on when the call gives up, and the next call joins it.
/// So calls with a short limit reach a peer that is slow to answer. If it fails, nobody can
/// say that its peer had all of the limit, and a call that has joined it dials once more.
///
/// A peer that closes a connection in good order names the requests that it has not taken.
/// Those go out once more, on the next connection, and have what is left of their time limit.
/// Nobody can tell when a peer or a proxy breaks HTTP/2 and names one that it has taken: that
/// one is done twice.
///
/// A call that fails with `UNAVAILABLE` can have arrived, as with any channel: the next dial
/// can succeed and take the request in the moment in which the call hears of the failure.
#[derive(Clone)]
pub struct Channel {
    calls: transport::Channel,
    dials: Arc<Dials>,
    writer: Arc<Writer>,
}

impl Channel {
    /// Dials `endpoint` by `connector` with its first call.
    pub fn over<C>(endpoint: Endpoint, connector: C) -> Self
    where
        C: Service<Uri> + Send + 'static,
        C::Response: rt::Read + rt::Write + Send + Unpin + 'static,
        C::Future: Send,
        C::Error: Into<StdError>,
    {
        let dials = Arc::new(Dials::new());
        let writer = Writer::to(endpoint.uri());
        let calls = endpoint.connect_with_connector_lazy(dials.counting(connector));
        Self {
            calls,
            dials,
            writer,
        }
    }

    /// Is connected when this returns, or an error.
    pub(super) async fn connected(
        endpoint: Endpoint,
        connector: Within,
    ) -> Result<Self, transport::Error> {
        let dials = Arc::new(Dials::new());
        let connector = dials.counting(connector);
        let writer = Writer::to(endpoint.uri());
        let calls = endpoint.connect_with_connector(connector).await?;
        Ok(Self {
            calls,
            dials,
            writer,
        })
    }
}

impl std::fmt::Debug for Channel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.calls.fmt(f)
    }
}

impl Service<Request<Body>> for Channel {
    type Response = Response<Body>;
    type Error = StdError;
    type Future = BoxFuture<Self::Response, Self::Error>;

    /// Always, so that a call for which tonic's queue has no room yet waits as one that is
    /// in it, and hears of a failed dial too.
    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let (mut head, body) = request.into_parts();
        let ends = end_of(&head);
        let write = match self.writer.name(&mut head) {
            Ok(write) => write,
            Err(refused) => return Box::pin(std::future::ready(Err(refused.into()))),
        };
        let mut calls = self.calls.clone();
        let dials = Arc::clone(&self.dials);
        Box::pin(async move {
            // Until the call ends here, and all its tries have the same name.
            let _write = write;
            let mut waiting = Waiting::on(dials);
            let mut body = body;
            // The last dial that had begun when the request came back first.
            let mut first = None;
            loop {
                // No connection of an earlier dial gets the request now.
                let since = waiting.seat.dials.last();
                let back = match waiting.answer(&mut calls, &head, body).await {
                    Ended::Unsent(back) => back,
                    Ended::Done(answer) => return answer,
                };
                // Nobody notices at once that a connection is closing, so it can get the request
                // again. A try that began after a new dial can't have gone to it, and is the last.
                if first.is_some_and(|first| since > first || !back.is_closing) {
                    return Err(never_taken(back.why));
                }
                first.get_or_insert_with(|| waiting.seat.dials.last());
                body = back.body;
                if let Some(ends) = ends {
                    // tonic would give the next try the whole time again, and tell the peer so.
                    leave(&mut head, ends.saturating_duration_since(Instant::now()));
                }
                // It waits without a break, so that nobody gives up a dial that is going on.
                waiting = Waiting::on(Arc::clone(&waiting.seat.dials));
            }
        })
    }
}

/// How a call ended.
enum Ended {
    Done(Result<Response<Body>, StdError>),
    Unsent(Unsent),
}

/// The peer has not taken a request. No dial has failed that its call waited for: the connection
/// was closing or had no room, or the dial was left before.
struct Unsent {
    body: Body,
    why: StdError,
    is_closing: bool,
}

/// A call that may have to wait for a dial.
struct Waiting {
    seat: Arc<Seat>,
    /// The dials that it can wait for are the ones after this.
    past: u64,
}

impl Waiting {
    fn on(dials: Arc<Dials>) -> Self {
        let (seat, past) = Seat::among(dials);
        let seat = Arc::new(seat);
        Self { seat, past }
    }

    /// The request to send, which goes `back` if no connection takes it.
    fn sent(&self, head: &Parts, body: Body, back: oneshot::Sender<Back>) -> Request<Body> {
        // Without a body, the head is the whole request, and the peer can have it. So it does
        // not come back.
        let body = if body.is_end_stream() {
            self.seat.leave();
            body
        } else {
            Body::new(Tracked::new(body, Arc::clone(&self.seat), back))
        };
        Request::from_parts(head.clone(), body)
    }

    async fn answer(&self, calls: &mut transport::Channel, head: &Parts, body: Body) -> Ended {
        let (back, mut comes_back) = oneshot::channel();
        let answer = async {
            poll_fn(|cx| calls.poll_ready(cx)).await?;
            calls.call(self.sent(head, body, back)).await
        };
        let error = tokio::select! {
            biased;
            answer = answer => match answer {
                Ok(answer) => return Ended::Done(Ok(answer)),
                Err(error) => error,
            },
            why = self.failed_dial() => return Ended::Done(Err(never_taken(why))),
        };
        let refusal = Refusal::of(&error);
        let back = if refusal.is_some() {
            // The connection may drop the request a moment after it has failed the call.
            comes_back.await.ok()
        } else {
            comes_back.try_recv().ok()
        };
        let Some(Back { dial, way, body }) = back else {
            return Ended::Done(Err(error.into()));
        };
        if is_taken(way, refusal.as_ref()) {
            return Ended::Done(Err(error.into()));
        }
        if way != Way::Waiting || dial <= self.past || !comes_from_a_dial(&error) {
            let is_closing = matches!(refusal, Some(Refusal::Goodbye | Refusal::Dropped));
            let why = error.into();
            return Ended::Unsent(Unsent {
                body,
                why,
                is_closing,
            });
        }
        self.seat.dials.failed.send_if_modified(|last| {
            let is_later = last.dial < dial;
            if is_later {
                let why = Status::unavailable(with_causes(&error));
                *last = Failed { dial, why };
            }
            is_later
        });
        Ended::Done(Err(never_taken(error)))
    }

    /// Waits until a dial has failed for which the request waited.
    async fn failed_dial(&self) -> Status {
        let mut failed = self.seat.dials.failed.subscribe();
        let mine = |last: &Failed| last.dial > self.past && !self.seat.is_left();
        let last = failed.wait_for(mine).await;
        let last = last.expect("this call has the sender");
        self.seat.leave();
        Status::new(last.why.code(), last.why.message())
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        self.seat.leave();
    }
}

fn never_taken(why: impl Into<StdError>) -> StdError {
    super::NeverTaken(why.into()).into()
}

/// When a call ends by its own time limit.
fn end_of(head: &Parts) -> Option<Instant> {
    let limit = head.headers.get(TIME_LIMIT)?.to_str().ok()?;
    Instant::now().checked_add(crate::relay::parsed_timeout(limit)?)
}

/// Let `head` say that its call has `left` of its time limit.
fn leave(head: &mut Parts, left: Duration) {
    let mut request = tonic::Request::new(());
    request.set_timeout(left);
    let mut headers = request.into_parts().0.into_headers();
    if let Some(left) = headers.remove(TIME_LIMIT) {
        head.headers.insert(TIME_LIMIT, left);
    }
}

/// Whether no connection came up. A connection that takes no more calls fails them too.
fn comes_from_a_dial(error: &transport::Error) -> bool {
    with_sources(error).any(|error| error.is::<ConnectError>())
}

/// Whether the peer may have taken a request that came back like this.
fn is_taken(way: Way, refusal: Option<&Refusal>) -> bool {
    match (way, refusal) {
        (Way::Waiting, _) => false,
        (_, None) | (Way::Out, Some(Refusal::Dropped)) => true,
        (_, Some(_)) => false,
    }
}

/// Why a request was not taken.
enum Refusal {
    /// The peer closes the connection in good order and names the last request that it has
    /// taken. Those end with another error if the connection does.
    Goodbye,
    /// The peer takes no more requests at once.
    NoRoom,
    /// The connection has dropped the request before its turn came.
    Dropped,
}

impl Refusal {
    fn of(error: &transport::Error) -> Option<Self> {
        with_sources(error).find_map(|error| {
            if let Some(error) = error.downcast_ref::<hyper::Error>() {
                return error.is_canceled().then_some(Self::Dropped);
            }
            let error = error.downcast_ref::<h2::Error>()?;
            match error.reason()? {
                h2::Reason::NO_ERROR if error.is_remote() && error.is_go_away() => {
                    Some(Self::Goodbye)
                }
                h2::Reason::REFUSED_STREAM if error.is_remote() && error.is_reset() => {
                    Some(Self::NoRoom)
                }
                _ => None,
            }
        })
    }
}

/// For the calls that get no error with sources.
fn with_causes(error: &transport::Error) -> String {
    let all: Vec<_> = with_sources(error).map(ToString::to_string).collect();
    all.join(": ")
}

fn with_sources(error: &transport::Error) -> impl Iterator<Item = &(dyn Error + 'static)> {
    let first: &(dyn Error + 'static) = error;
    std::iter::successors(Some(first), |&error| error.source())
}

#[cfg(test)]
#[path = "channel_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "channel/refusal_tests.rs"]
mod refusal_tests;

#[cfg(test)]
#[path = "channel/closing_tests.rs"]
mod closing_tests;
