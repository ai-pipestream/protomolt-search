//! The bearer check on a request head, so a server answers a caller
//! without a valid token before it reads any of the request body.

use std::convert::Infallible;
use std::sync::Arc;
use std::task::{Context, Poll};

use tonic::codegen::http::{HeaderMap, Request, Response};
use tonic::codegen::{BoxFuture, Service};
use tonic::server::NamedService;

use super::principals::Principals;

type Answer = Response<tonic::body::Body>;

/// The refusal for a request head that carries no valid token, or `None`
/// when the head is admitted. Without principals every head is admitted.
pub fn refuse_head(principals: Option<&Principals>, headers: &HeaderMap) -> Option<Answer> {
    let status = principals?.authenticate_head(headers).err()?;
    Some(status.into_http())
}

/// A generated gRPC server behind [`refuse_head`]. Its handlers still
/// authenticate, which is where they learn the principal; this check only
/// decides whether the body is worth reading.
#[derive(Clone)]
pub struct BearerGate<S> {
    principals: Option<Arc<Principals>>,
    inner: S,
}

impl<S> BearerGate<S> {
    pub fn new(inner: S, principals: Option<Arc<Principals>>) -> Self {
        BearerGate { principals, inner }
    }
}

impl<S, B> Service<Request<B>> for BearerGate<S>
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
        match refuse_head(self.principals.as_deref(), request.headers()) {
            Some(refusal) => Box::pin(std::future::ready(Ok(refusal))),
            None => self.inner.call(request),
        }
    }
}

impl<S: NamedService> NamedService for BearerGate<S> {
    const NAME: &'static str = S::NAME;
}
