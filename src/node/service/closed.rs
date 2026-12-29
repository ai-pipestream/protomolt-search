//! A shard that answers no call, because it does not have the rows that it should.

use std::convert::Infallible;
use std::sync::{Arc, RwLock};
use std::task::{Context, Poll};

use tonic::codegen::http::{Request, Response};
use tonic::codegen::{BoxFuture, Service};
use tonic::server::NamedService;
use tonic::Status;

use crate::node::NodeServiceImpl;

type Answer = Response<tonic::body::Body>;

/// The calls that a closed shard still takes: an image can give it the rows.
const GIVE_IT_ROWS: [&str; 2] = ["/InstallSnapshot", "/InstallSnapshotFrom"];

/// Why the shard is closed, if it is.
#[derive(Clone, Default)]
pub(in crate::node) struct Closed(Arc<RwLock<Option<String>>>);

impl Closed {
    fn reason(&self) -> Option<String> {
        self.0.read().expect("closed lock").clone()
    }

    /// Returns why it was closed before.
    fn set(&self, reason: Option<String>) -> Option<String> {
        std::mem::replace(&mut self.0.write().expect("closed lock"), reason)
    }

    fn refusal_of(&self, path: &str) -> Option<Status> {
        if GIVE_IT_ROWS.iter().any(|call| path.ends_with(call)) {
            return None;
        }
        self.reason()
            .map(|reason| Status::unavailable(format!("this shard is closed: {reason}")))
    }
}

impl NodeServiceImpl {
    /// Refuse every call for `reason`, but for an image, which can give the shard
    /// the rows that it lacks. A search would get an answer without them, and a
    /// write would go to a shard that is not the real one. `None` opens it again.
    pub fn close_for(&self, reason: Option<String>) {
        if self.closed.reason() == reason {
            return;
        }
        if let Some(reason) = &reason {
            self.fence_all_but_images(reason.clone());
        }
        if let Some(before) = self.closed.set(reason) {
            self.lift_ingest_fence(&before);
        }
    }

    /// Why the shard is closed, if it is ([`Self::close_for`]).
    pub fn closed_for(&self) -> Option<String> {
        self.closed.reason()
    }
}

/// The server of a shard, which asks first whether that is closed.
#[derive(Clone)]
pub struct WhileOpen<S> {
    closed: Closed,
    inner: S,
}

impl<S> WhileOpen<S> {
    pub(in crate::node) fn of(node: &NodeServiceImpl, inner: S) -> Self {
        let closed = node.closed.clone();
        WhileOpen { closed, inner }
    }
}

impl<S, B> Service<Request<B>> for WhileOpen<S>
where
    S: Service<
        Request<B>,
        Response = Answer,
        Error = Infallible,
        Future = BoxFuture<Answer, Infallible>,
    >,
{
    type Response = Answer;
    type Error = Infallible;
    type Future = BoxFuture<Answer, Infallible>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request<B>) -> Self::Future {
        match self.closed.refusal_of(request.uri().path()) {
            Some(refusal) => Box::pin(std::future::ready(Ok(refusal.into_http()))),
            None => self.inner.call(request),
        }
    }
}

impl<S: NamedService> NamedService for WhileOpen<S> {
    const NAME: &'static str = S::NAME;
}
