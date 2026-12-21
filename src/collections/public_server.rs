//! The public `SearchService` as a listener mounts it. The bearer check
//! runs on the request head, so a caller without a valid token is answered
//! before the service reads any of its body, and the decode ceiling
//! follows the call: a query is held to a small one, and only the calls
//! that carry documents get the large one.

use std::convert::Infallible;
use std::task::{Context, Poll};

use tonic::codegen::{http, Body, BoxFuture, Service, StdError};
use tonic::server::NamedService;

use super::*;

/// The calls whose request carries documents, a descriptor set or sample
/// vectors. Every other call, a new one included, is a query.
pub(super) const PAYLOAD_CALLS: [&str; 4] = [
    "RoutedIngestMapped",
    "PlanIndex",
    "DescribeSchema",
    "OptimizeDensePolicy",
];

/// The public search surface as the tower service a listener mounts.
#[derive(Clone)]
pub struct PublicSearchServer {
    set: Arc<CollectionSet>,
    max_message_bytes: usize,
    max_search_message_bytes: usize,
}

impl PublicSearchServer {
    pub(super) fn new(set: CollectionSet, max_message_bytes: usize) -> Self {
        PublicSearchServer {
            set: Arc::new(set),
            max_message_bytes,
            max_search_message_bytes: crate::MAX_SEARCH_MESSAGE_BYTES.min(max_message_bytes),
        }
    }

    /// The decode ceiling of the calls that carry a query. It starts at
    /// [`crate::MAX_SEARCH_MESSAGE_BYTES`] and never sits above the large
    /// ceiling.
    pub fn max_search_message_size(mut self, bytes: usize) -> Self {
        self.max_search_message_bytes = bytes.min(self.max_message_bytes);
        self
    }

    /// The decode ceiling for the call at `path`.
    fn decode_ceiling(&self, path: &str) -> usize {
        let method = path
            .strip_prefix('/')
            .and_then(|rest| rest.strip_prefix(<Self as NamedService>::NAME))
            .and_then(|rest| rest.strip_prefix('/'));
        if method.is_some_and(|method| PAYLOAD_CALLS.contains(&method)) {
            self.max_message_bytes
        } else {
            self.max_search_message_bytes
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
        let principals = self.set.principals.as_deref();
        if let Some(refusal) = crate::security::refuse_head(principals, request.headers()) {
            return Box::pin(std::future::ready(Ok(refusal)));
        }
        SearchServiceServer::from_arc(Arc::clone(&self.set))
            .max_decoding_message_size(self.decode_ceiling(request.uri().path()))
            .max_encoding_message_size(self.max_message_bytes)
            .call(request)
    }
}

impl NamedService for PublicSearchServer {
    const NAME: &'static str = <SearchServiceServer<CollectionSet> as NamedService>::NAME;
}
