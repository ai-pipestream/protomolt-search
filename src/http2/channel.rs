//! A channel whose waiting calls end together when a dial has failed.

use std::error::Error;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::Arc;
use std::task::{Context, Poll};

use http_body::{Body as _, Frame, SizeHint};
use hyper::rt;
use tokio::sync::{oneshot, watch};
use tonic::body::Body;
use tonic::codegen::http::{request::Parts, Request, Response, Uri};
use tonic::codegen::{BoxFuture, Bytes, Service, StdError};
use tonic::transport::{self, Endpoint};
use tonic::{ConnectError, Status};

use super::tcp::Within;

/// A channel to one peer, as tonic's own, but a dial that fails ends every call that
/// waits for it.
///
/// tonic gives the error of a dial to one of the waiting calls. The next one dials again
/// and waits as long, and so on: with a peer that answers nothing, the tenth call waits ten
/// times the limit of a dial. A call that is made after the failure dials again here too.
#[derive(Clone)]
pub struct Channel {
    calls: transport::Channel,
    dials: Arc<Dials>,
}

impl Channel {
    /// Dials `endpoint` by `connector` with its first call.
    pub fn over<C>(endpoint: Endpoint, connector: C) -> Self
    where
        C: Service<Uri> + Send + 'static,
        C::Response: rt::Read + rt::Write + Send + Unpin + 'static,
        C::Future: Send,
        StdError: From<C::Error> + Send,
    {
        let dials = Arc::<Dials>::default();
        let calls = endpoint.connect_with_connector_lazy(dials.counting(connector));
        Self { calls, dials }
    }

    /// Is connected when this returns, or an error.
    pub(super) async fn connected(
        endpoint: Endpoint,
        connector: Within,
    ) -> Result<Self, transport::Error> {
        let dials = Arc::<Dials>::default();
        let connector = dials.counting(connector);
        let calls = endpoint.connect_with_connector(connector).await?;
        Ok(Self { calls, dials })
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

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.calls.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let (head, body) = request.into_parts();
        let waiting = Waiting::on(&self.dials);
        let (request, back) = waiting.sent(&head, body);
        let first = self.calls.call(request);
        let mut calls = self.calls.clone();
        Box::pin(async move {
            let body = match waiting.answer(first, back).await {
                Ended::Unsent(_, body) => body,
                Ended::Done(answer) => return answer,
            };
            // That dial was begun before this call, which gets one of its own.
            poll_fn(|cx| calls.poll_ready(cx)).await?;
            let (request, back) = waiting.sent(&head, body);
            match waiting.answer(calls.call(request), back).await {
                Ended::Unsent(why, _) => Err(why.into()),
                Ended::Done(answer) => answer,
            }
        })
    }
}

/// The dials of one channel, counted from 1.
struct Dials {
    begun: AtomicU64,
    /// The last dial that is not one of a call made now: it has failed, or a call that waited
    /// for it has ended. Nobody drives a dial that no call waits for, so it can be of any age.
    past: AtomicU64,
    failed: watch::Sender<Failed>,
}

/// The last dial that failed.
#[derive(Clone)]
struct Failed {
    dial: u64,
    why: Status,
}

impl Default for Dials {
    fn default() -> Self {
        let none = Failed {
            dial: 0,
            why: Status::ok(""),
        };
        Self {
            begun: AtomicU64::new(0),
            past: AtomicU64::new(0),
            failed: watch::Sender::new(none),
        }
    }
}

impl Dials {
    fn counting<C>(self: &Arc<Self>, connector: C) -> Counting<C> {
        let dials = Arc::clone(self);
        Counting { connector, dials }
    }

    /// The dial that is going on, or the last one. It is none of a later call.
    fn leave(&self) -> u64 {
        let dial = self.begun.load(SeqCst);
        self.past.fetch_max(dial, SeqCst);
        dial
    }
}

/// Counts the dials that `connector` begins.
struct Counting<C> {
    connector: C,
    dials: Arc<Dials>,
}

impl<C: Service<Uri>> Service<Uri> for Counting<C> {
    type Response = C::Response;
    type Error = C::Error;
    type Future = C::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.connector.poll_ready(cx)
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        self.dials.begun.fetch_add(1, SeqCst);
        self.connector.call(uri)
    }
}

/// How a call ended.
enum Ended {
    Done(Result<Response<Body>, StdError>),
    /// With a dial from before the call. Its request has not gone out, and its body is back.
    Unsent(Status, Body),
}

/// A request that no connection has taken, with the dial that it came back from.
struct Back {
    dial: u64,
    body: Body,
}

/// A call that may have to wait for a dial.
struct Waiting {
    dials: Arc<Dials>,
    /// Its own dials are the ones after this.
    past: u64,
    /// A connection has taken the request.
    gone_out: Arc<AtomicBool>,
}

impl Waiting {
    fn on(dials: &Arc<Dials>) -> Self {
        Self {
            dials: Arc::clone(dials),
            past: dials.past.load(SeqCst),
            gone_out: Arc::default(),
        }
    }

    /// The request to send, and where it comes back unsent.
    fn sent(&self, head: &Parts, body: Body) -> (Request<Body>, oneshot::Receiver<Back>) {
        let (back, comes_back) = oneshot::channel();
        // An empty body stays one. `Body::new` would ask the tracked one for its end.
        let body = if body.is_end_stream() {
            self.gone_out.store(true, SeqCst);
            body
        } else {
            let tracked = Body::new(Tracked {
                body,
                dials: Arc::clone(&self.dials),
                gone_out: Arc::clone(&self.gone_out),
                back: Some(back),
            });
            self.gone_out.store(false, SeqCst);
            tracked
        };
        (Request::from_parts(head.clone(), body), comes_back)
    }

    async fn answer(
        &self,
        answer: impl Future<Output = Result<Response<Body>, transport::Error>>,
        mut back: oneshot::Receiver<Back>,
    ) -> Ended {
        let error = tokio::select! {
            biased;
            answer = answer => match answer {
                Ok(answer) => return Ended::Done(Ok(answer)),
                Err(error) => error,
            },
            why = self.failed_dial() => return Ended::Done(Err(why.into())),
        };
        if !comes_from_a_dial(&error) {
            return Ended::Done(Err(error.into()));
        }
        let Ok(Back { dial, body }) = back.try_recv() else {
            return Ended::Done(Err(error.into()));
        };
        let why = Status::from_error(error.into());
        self.dials.failed.send_if_modified(|last| {
            let is_later = last.dial < dial;
            if is_later {
                let why = Status::new(why.code(), why.message());
                *last = Failed { dial, why };
            }
            is_later
        });
        if dial > self.past {
            return Ended::Done(Err(why.into()));
        }
        Ended::Unsent(why, body)
    }

    /// Waits until a dial of this call has failed while the request waited for it.
    async fn failed_dial(&self) -> Status {
        let mut failed = self.dials.failed.subscribe();
        let mine = |last: &Failed| last.dial > self.past && !self.gone_out.load(SeqCst);
        let last = failed.wait_for(mine).await;
        let last = last.expect("this call has the sender");
        Status::new(last.why.code(), last.why.message())
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        if !self.gone_out.load(SeqCst) {
            self.dials.leave();
        }
    }
}

fn comes_from_a_dial(error: &transport::Error) -> bool {
    let mut next: Option<&(dyn Error + 'static)> = Some(error);
    while let Some(error) = next {
        if error.is::<ConnectError>() {
            return true;
        }
        next = error.source();
    }
    false
}

/// The body of a request. A connection looks at it when it takes the request, and nobody
/// before.
struct Tracked {
    body: Body,
    dials: Arc<Dials>,
    gone_out: Arc<AtomicBool>,
    back: Option<oneshot::Sender<Back>>,
}

impl http_body::Body for Tracked {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        self.gone_out.store(true, SeqCst);
        Pin::new(&mut self.body).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.gone_out.store(true, SeqCst);
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.gone_out.store(true, SeqCst);
        self.body.size_hint()
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        let Some(back) = self.back.take() else { return };
        if !self.gone_out.load(SeqCst) {
            // The channel drops the request with the error of its dial, before it begins
            // another one.
            let dial = self.dials.leave();
            let body = std::mem::replace(&mut self.body, Body::empty());
            // A call that was given up does not wait for it.
            let _ = back.send(Back { dial, body });
        }
    }
}

#[cfg(test)]
#[path = "channel_tests.rs"]
mod tests;
