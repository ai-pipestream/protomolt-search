//! A tap on one route of a served gRPC service: it keeps the request
//! bytes of every call to that route, counts the calls that arrived and
//! the ones dropped before the handler answered, and can hold them all
//! at the door until the test opens it.

use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use tokio::sync::watch;
use tonic::body::Body;
use tonic::codegen::{http, BoxFuture, Service};
use tonic::server::NamedService;

/// How long a test waits for a call it expects before failing.
const PATIENCE: Duration = Duration::from_secs(20);

/// The tapped route's calls so far.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Calls {
    /// Calls whose request arrived in full.
    pub arrived: usize,
    /// Calls dropped before the handler answered: the caller went away.
    pub dropped: usize,
}

pub struct Tap {
    route: &'static str,
    requests: Mutex<Vec<Bytes>>,
    calls: watch::Sender<Calls>,
    open: watch::Sender<bool>,
}

impl Tap {
    /// A tap that lets every call through.
    pub fn open(route: &'static str) -> Arc<Self> {
        Self::new(route, true)
    }

    /// A tap that holds every call until [`Tap::release`].
    pub fn held(route: &'static str) -> Arc<Self> {
        Self::new(route, false)
    }

    fn new(route: &'static str, open: bool) -> Arc<Self> {
        Arc::new(Self {
            route,
            requests: Mutex::new(Vec::new()),
            calls: watch::Sender::new(Calls::default()),
            open: watch::Sender::new(open),
        })
    }

    pub fn release(&self) {
        self.open.send_replace(true);
    }

    pub fn calls(&self) -> Calls {
        *self.calls.borrow()
    }

    /// Wait until the call counts satisfy `reached`; a count that never
    /// gets there fails the test instead of hanging it.
    pub async fn until(&self, what: &str, reached: impl Fn(Calls) -> bool) {
        let mut calls = self.calls.subscribe();
        let seen = tokio::time::timeout(PATIENCE, calls.wait_for(|calls| reached(*calls))).await;
        assert!(
            seen.is_ok(),
            "{} never saw {what}: {:?}",
            self.route,
            self.calls()
        );
    }

    /// Every request the route received, decoded, in arrival order.
    pub fn requests<M: prost::Message + Default>(&self) -> Vec<M> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .map(|frame| {
                assert_eq!(frame[0], 0, "the tapped request is not compressed");
                M::decode(&frame[5..]).unwrap()
            })
            .collect()
    }

    pub fn wrap<S>(self: &Arc<Self>, inner: S) -> Tapped<S> {
        Tapped {
            inner,
            tap: Arc::clone(self),
        }
    }
}

/// One held call. Dropping it unanswered is how the server sees its
/// caller cancel.
struct InFlight {
    tap: Arc<Tap>,
    answered: bool,
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if !self.answered {
            self.tap.calls.send_modify(|calls| calls.dropped += 1);
        }
    }
}

#[derive(Clone)]
pub struct Tapped<S> {
    inner: S,
    tap: Arc<Tap>,
}

impl<S: NamedService> NamedService for Tapped<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> Service<http::Request<Body>> for Tapped<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Infallible>;

    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Infallible>> {
        // The wrapped generated tonic servers are always ready.
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let tapped = request.uri().path().rsplit('/').next() == Some(self.tap.route);
        let tap = Arc::clone(&self.tap);
        let mut inner = self.inner.clone();
        Box::pin(async move {
            if !tapped {
                return inner.call(request).await;
            }
            let (parts, body) = request.into_parts();
            let frame = body.collect().await.expect("request body").to_bytes();
            tap.requests.lock().unwrap().push(frame.clone());
            let mut flight = InFlight {
                tap: Arc::clone(&tap),
                answered: false,
            };
            tap.calls.send_modify(|calls| calls.arrived += 1);
            let mut open = tap.open.subscribe();
            open.wait_for(|open| *open).await.expect("the tap is alive");
            let request = http::Request::from_parts(parts, Body::new(Full::new(frame)));
            let response = inner.call(request).await;
            flight.answered = true;
            response
        })
    }
}
