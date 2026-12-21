//! Request bounds of the public `SearchService` server: the bearer check
//! is answered from the request head, before any of the body is read.

mod common;

use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use http_body::Frame;
use http_body_util::BodyExt;
use pipestream_search::collections::CollectionSet;
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::pb::{AccessAction, Bm25SearchRequest};
use pipestream_search::security::{PrincipalConfig, Principals};
use prost::Message;
use tonic::codegen::{http, Service};
use tonic::{Code, Status};

const TOKEN: &str = "reader-token-0123456789abcdef";
const SEARCH: &str = "/ai.protomolt.search.v1.SearchService/";
/// The size of one HTTP/2 DATA frame as the body hands them out.
const FRAME_BYTES: usize = 64 * 1024;

/// One framed gRPC message, handed to the server a frame at a time and
/// counting the bytes the server asked for.
struct CountedBody {
    wire: Bytes,
    pulled: Arc<AtomicUsize>,
}

impl http_body::Body for CountedBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        if self.wire.is_empty() {
            return Poll::Ready(None);
        }
        let take = self.wire.len().min(FRAME_BYTES);
        let frame = self.wire.split_to(take);
        self.pulled.fetch_add(frame.len(), Ordering::SeqCst);
        Poll::Ready(Some(Ok(Frame::data(frame))))
    }
}

/// `message` under the five-byte gRPC prefix.
fn framed(message: &impl Message) -> Bytes {
    let mut wire = Vec::with_capacity(5 + message.encoded_len());
    wire.push(0);
    wire.extend_from_slice(&u32::try_from(message.encoded_len()).unwrap().to_be_bytes());
    message.encode(&mut wire).unwrap();
    wire.into()
}

/// What the server answered and how much of the request it read.
struct Answer {
    status: Status,
    pulled: usize,
    sent: usize,
}

/// One call on the server exactly as a listener mounts it, with
/// `authorization` as the raw header value.
async fn call(
    set: &CollectionSet,
    method: &str,
    authorization: Option<&str>,
    message: &impl Message,
) -> Answer {
    let wire = framed(message);
    let sent = wire.len();
    let pulled = Arc::new(AtomicUsize::new(0));
    let body = CountedBody {
        wire,
        pulled: Arc::clone(&pulled),
    };
    let mut request = http::Request::builder()
        .method("POST")
        .uri(format!("{SEARCH}{method}"))
        .header("content-type", "application/grpc")
        .header("te", "trailers");
    if let Some(value) = authorization {
        request = request.header("authorization", value);
    }
    let request = request.body(tonic::body::Body::new(body)).unwrap();
    let mut server = set
        .clone()
        .into_server(pipestream_search::MAX_MESSAGE_BYTES);
    let response = server.call(request).await.unwrap();
    let (head, body) = response.into_parts();
    let status = match Status::from_header_map(&head.headers) {
        Some(status) => status,
        None => {
            let trailers = body.collect().await.unwrap().trailers().cloned();
            Status::from_header_map(&trailers.expect("a gRPC answer ends in trailers"))
                .expect("the trailers carry grpc-status")
        }
    };
    Answer {
        status,
        pulled: pulled.load(Ordering::SeqCst),
        sent,
    }
}

/// A set that demands a bearer token, over a coordinator with no shards:
/// every call here is answered before any shard would be asked.
fn guarded_set() -> CollectionSet {
    let principals = Principals::from_configs(&[PrincipalConfig {
        name: "reader".into(),
        token: TOKEN.into(),
        ..Default::default()
    }])
    .unwrap()
    .with_policy(common::access_policy(
        &["reader"],
        &[""],
        &[AccessAction::Search],
    ))
    .unwrap();
    CollectionSet::single(CoordinatorServiceImpl::new(Vec::new()))
        .with_principals(Arc::new(principals))
}

fn search_of(text_bytes: usize) -> Bm25SearchRequest {
    Bm25SearchRequest {
        text: "a".repeat(text_bytes),
        k: 1,
        ..Default::default()
    }
}

#[tokio::test]
async fn a_bad_token_is_refused_before_any_of_its_body_is_read() {
    let set = guarded_set();
    let oversized = search_of(8 << 20);
    let refusals = [
        (None, "missing authorization"),
        (Some("Basic abc"), "not a Bearer"),
        (Some("Bearer nope-nope-nope-nope-nope"), "not recognized"),
    ];
    for (authorization, names) in refusals {
        let answer = call(&set, "Bm25Search", authorization, &oversized).await;
        assert_eq!(
            answer.status.code(),
            Code::Unauthenticated,
            "{authorization:?}: {:?}",
            answer.status
        );
        assert!(
            answer.status.message().contains(names),
            "{authorization:?}: {}",
            answer.status.message()
        );
        assert_eq!(
            answer.pulled, 0,
            "{authorization:?}: the server read {} of {} request bytes before refusing",
            answer.pulled, answer.sent
        );
    }
}
