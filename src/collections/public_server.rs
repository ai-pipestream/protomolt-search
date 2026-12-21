//! The public `SearchService` as a listener mounts it. The bearer check
//! runs on the request head, so a caller without a valid token is answered
//! before any of its body is read.

use std::convert::Infallible;
use std::task::{Context, Poll};

use tonic::codegen::{http, Body, BoxFuture, Service, StdError};
use tonic::server::NamedService;

use super::*;

/// The public search surface as the tower service a listener mounts.
#[derive(Clone)]
pub struct PublicSearchServer {
    set: Arc<CollectionSet>,
    max_message_bytes: usize,
}

impl PublicSearchServer {
    pub(super) fn new(set: CollectionSet, max_message_bytes: usize) -> Self {
        PublicSearchServer {
            set: Arc::new(set),
            max_message_bytes,
        }
    }
}

impl<B> Service<http::Request<B>> for PublicSearchServer
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        // The handlers authenticate again to learn the principal; this
        // check only decides whether the body is worth reading.
        if let Some(principals) = &self.set.principals {
            if let Err(status) = principals.authenticate_head(request.headers()) {
                return Box::pin(std::future::ready(Ok(status.into_http())));
            }
        }
        SearchServiceServer::from_arc(Arc::clone(&self.set))
            .max_decoding_message_size(self.max_message_bytes)
            .max_encoding_message_size(self.max_message_bytes)
            .call(request)
    }
}

impl NamedService for PublicSearchServer {
    const NAME: &'static str = <SearchServiceServer<CollectionSet> as NamedService>::NAME;
}
