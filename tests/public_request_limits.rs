//! Request bounds of the public `SearchService` server: the bearer check
//! is answered from the request head, before any of the body is read, and
//! the decode ceiling follows the call.

mod common;

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use http_body::Frame;
use http_body_util::BodyExt;
use pipestream_search::collections::{ClusterControlSet, CollectionSet, PublicSearchServer};
use pipestream_search::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::pb::search_service_client::SearchServiceClient;
use pipestream_search::pb::{
    routed_ingest_mapped_request::Payload, AccessAction, Bm25SearchRequest, DescribeSchemaRequest,
    OptimizeDensePolicyRequest, PlanIndexRequest, RegisterNodeRequest, RoutedIngestMappedRequest,
    RoutedMappedDocument, SetRuntimeKnobRequest,
};
use pipestream_search::security::{PrincipalConfig, Principals};
use pipestream_search::{MAX_MESSAGE_BYTES, MAX_SEARCH_MESSAGE_BYTES};
use prost::Message;
use tonic::codegen::{http, Service};
use tonic::{Code, Status};

const TOKEN: &str = "reader-token-0123456789abcdef";
const SEARCH: &str = "/ai.protomolt.search.v1.SearchService/";
const SET_KNOB: &str = "/ai.protomolt.search.v1.DiagnosticsService/SetRuntimeKnob";
const REGISTER_NODE: &str = "/ai.protomolt.search.v1.ClusterControl/RegisterNode";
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

/// One call on the set's default server, with `authorization` as the raw
/// header value.
async fn call(
    set: &CollectionSet,
    method: &str,
    authorization: Option<&str>,
    message: &impl Message,
) -> Answer {
    let server = set.clone().into_server(MAX_MESSAGE_BYTES);
    call_on(server, method, authorization, message).await
}

/// One search call on `server`.
async fn call_on(
    server: PublicSearchServer,
    method: &str,
    authorization: Option<&str>,
    message: &impl Message,
) -> Answer {
    call_at(server, &format!("{SEARCH}{method}"), authorization, message).await
}

/// One call at `path` on `server`, exactly as a listener mounts it.
async fn call_at<S>(
    mut server: S,
    path: &str,
    authorization: Option<&str>,
    message: &impl Message,
) -> Answer
where
    S: Service<
        http::Request<tonic::body::Body>,
        Response = http::Response<tonic::body::Body>,
        Error = Infallible,
    >,
{
    let wire = framed(message);
    let sent = wire.len();
    let pulled = Arc::new(AtomicUsize::new(0));
    let body = CountedBody {
        wire,
        pulled: Arc::clone(&pulled),
    };
    let mut request = http::Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", "application/grpc")
        .header("te", "trailers");
    if let Some(value) = authorization {
        request = request.header("authorization", value);
    }
    let request = request.body(tonic::body::Body::new(body)).unwrap();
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
        &[
            AccessAction::Search,
            AccessAction::Ingest,
            AccessAction::Admin,
        ],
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

/// A search whose encoding is exactly `encoded` bytes.
fn search_encoding_to(encoded: usize) -> Bm25SearchRequest {
    let mut request = search_of(encoded - 16);
    let short = encoded - request.encoded_len();
    request.text.push_str(&"a".repeat(short));
    assert_eq!(request.encoded_len(), encoded);
    request
}

fn bearer() -> String {
    format!("Bearer {TOKEN}")
}

/// The refusal tonic gives a message whose length prefix is over the
/// ceiling: answered from the first frame, the rest never asked for.
fn assert_too_large(answer: &Answer, limit: usize, what: &str) {
    assert_eq!(
        answer.status.code(),
        Code::OutOfRange,
        "{what}: {:?}",
        answer.status
    );
    let names = format!("the limit is: {limit} bytes");
    assert!(
        answer.status.message().contains(&names),
        "{what}: {}",
        answer.status.message()
    );
    assert_eq!(answer.pulled, FRAME_BYTES, "{what}: of {}", answer.sent);
}

/// The message was read whole and handed to its handler.
fn assert_handled(answer: &Answer, what: &str) {
    assert_ne!(
        answer.status.code(),
        Code::OutOfRange,
        "{what}: {:?}",
        answer.status
    );
    assert_eq!(answer.pulled, answer.sent, "{what}: {:?}", answer.status);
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

#[tokio::test]
async fn a_query_over_the_search_ceiling_is_refused_from_its_length_prefix() {
    let set = guarded_set();
    let at = search_encoding_to(MAX_SEARCH_MESSAGE_BYTES);
    let answer = call(&set, "Bm25Search", Some(&bearer()), &at).await;
    assert_handled(&answer, "a query at the ceiling");
    let over = search_encoding_to(MAX_SEARCH_MESSAGE_BYTES + 1);
    let answer = call(&set, "Bm25Search", Some(&bearer()), &over).await;
    assert_too_large(&answer, MAX_SEARCH_MESSAGE_BYTES, "one byte over");
    // A call the service does not know is measured as a query.
    let answer = call(&set, "NoSuchCall", Some(&bearer()), &over).await;
    assert_eq!(answer.status.code(), Code::Unimplemented);
    assert_eq!(answer.pulled, 0, "an unknown call's body is not read");
}

#[tokio::test]
async fn calls_that_carry_documents_keep_the_large_ceiling() {
    let set = guarded_set();
    let payload = vec![7u8; MAX_SEARCH_MESSAGE_BYTES + 1];
    let plan = PlanIndexRequest {
        descriptor_set: payload.clone(),
        ..Default::default()
    };
    let answer = call(&set, "PlanIndex", Some(&bearer()), &plan).await;
    assert_handled(&answer, "PlanIndex");
    let describe = DescribeSchemaRequest {
        descriptor_set: payload.clone(),
        ..Default::default()
    };
    let answer = call(&set, "DescribeSchema", Some(&bearer()), &describe).await;
    assert_handled(&answer, "DescribeSchema");
    let optimize = OptimizeDensePolicyRequest {
        query_vectors: vec![0.5; payload.len() / 4 + 1],
        ..Default::default()
    };
    let answer = call(&set, "OptimizeDensePolicy", Some(&bearer()), &optimize).await;
    assert_handled(&answer, "OptimizeDensePolicy");
    let document = RoutedIngestMappedRequest {
        payload: Some(Payload::Document(RoutedMappedDocument {
            stable_key: Vec::new(),
            document: payload,
        })),
    };
    let answer = call(&set, "RoutedIngestMapped", Some(&bearer()), &document).await;
    assert_handled(&answer, "RoutedIngestMapped");
    assert!(
        answer.status.message().contains("RoutedMappedBind"),
        "the ingest handler saw the document: {:?}",
        answer.status
    );
}

#[tokio::test]
async fn the_two_ceilings_are_set_apart() {
    const MIB: usize = 1024 * 1024;
    let set = guarded_set();
    // The large ceiling still bounds a call that carries documents.
    let plan = PlanIndexRequest {
        descriptor_set: vec![7u8; 8 * MIB],
        ..Default::default()
    };
    let server = set.clone().into_server(8 * MIB);
    let answer = call_on(server, "PlanIndex", Some(&bearer()), &plan).await;
    assert_too_large(&answer, 8 * MIB, "a payload over the large ceiling");
    // A large ceiling below the default search ceiling bounds queries too.
    let server = set.clone().into_server(2 * MIB);
    let query = search_encoding_to(2 * MIB + 1);
    let answer = call_on(server, "Bm25Search", Some(&bearer()), &query).await;
    assert_too_large(&answer, 2 * MIB, "a query over a small large ceiling");
    // The search ceiling moves by itself.
    let server = set
        .clone()
        .into_server(MAX_MESSAGE_BYTES)
        .max_search_message_size(MIB);
    let answer = call_on(server.clone(), "Bm25Search", Some(&bearer()), &query).await;
    assert_too_large(&answer, MIB, "a query over a lowered search ceiling");
    let answer = call_on(server, "PlanIndex", Some(&bearer()), &plan).await;
    assert_handled(&answer, "a payload under a lowered search ceiling");
}

/// The diagnostics service shares the listener and the tokens, so it
/// answers a bad token from the head too, and its requests are small.
#[tokio::test]
async fn diagnostics_refuse_a_bad_token_unread_and_hold_requests_small() {
    let server = || guarded_set().diagnostics().into_server(MAX_MESSAGE_BYTES);
    let oversized = SetRuntimeKnobRequest {
        name: "max_k".into(),
        value: "9".repeat(8 << 20),
    };
    for authorization in [None, Some("Bearer nope-nope-nope-nope-nope")] {
        let answer = call_at(server(), SET_KNOB, authorization, &oversized).await;
        assert_eq!(answer.status.code(), Code::Unauthenticated);
        assert_eq!(answer.pulled, 0, "{authorization:?}: of {}", answer.sent);
    }
    let answer = call_at(server(), SET_KNOB, Some(&bearer()), &oversized).await;
    assert_too_large(&answer, MAX_SEARCH_MESSAGE_BYTES, "a valid token");
    let small = SetRuntimeKnobRequest {
        name: "max_k".into(),
        value: "9".into(),
    };
    let answer = call_at(server(), SET_KNOB, Some(&bearer()), &small).await;
    assert_handled(&answer, "a small request");
    assert_eq!(answer.status.code(), Code::PermissionDenied);
}

/// Cluster control checks a certificate, not a token, and does so in its
/// handlers. Its requests are a few fields, so the ceiling is what bounds
/// a caller without one.
#[tokio::test]
async fn cluster_control_holds_a_request_to_the_small_ceiling() {
    let control = ClusterControlService::new(DurableControlPlane::in_memory(ControlPolicy {
        lease_ms: 60_000,
        replication_factor: 1,
        split_rows: 1_000_000,
        merge_rows: 1_000,
        compact_segments: 8,
        compact_tombstone_ppm: 100_000,
        history_limit: 8,
    }));
    let register = |node_id_bytes: usize| RegisterNodeRequest {
        node_id: "n".repeat(node_id_bytes),
        ..Default::default()
    };
    let over = register(MAX_SEARCH_MESSAGE_BYTES);
    let member = control.clone().into_server(MAX_MESSAGE_BYTES);
    let answer = call_at(member, REGISTER_NODE, None, &over).await;
    assert_too_large(&answer, MAX_SEARCH_MESSAGE_BYTES, "one control plane");
    let set = || ClusterControlSet::single(control.clone()).into_server(MAX_MESSAGE_BYTES);
    let answer = call_at(set(), REGISTER_NODE, None, &over).await;
    assert_too_large(&answer, MAX_SEARCH_MESSAGE_BYTES, "the control set");
    let answer = call_at(set(), REGISTER_NODE, None, &register(1024)).await;
    assert_handled(&answer, "a small request");
}

/// The same two refusals as a gRPC client sees them: a status, not a
/// broken stream, although the server answered while the request was
/// still being sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_still_sending_gets_the_refusal_as_a_status() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(guarded_set().into_server(MAX_MESSAGE_BYTES))
            .serve_with_incoming(pipestream_search::harness::nodelay_incoming(listener)),
    );
    let mut client = SearchServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let oversized = search_of(8 << 20);
    for (token, code) in [
        ("nope-nope-nope-nope-nope", Code::Unauthenticated),
        (TOKEN, Code::OutOfRange),
    ] {
        let mut request = tonic::Request::new(oversized.clone());
        let value = format!("Bearer {token}").parse().unwrap();
        request.metadata_mut().insert("authorization", value);
        let error = client.bm25_search(request).await.unwrap_err();
        assert_eq!(error.code(), code, "{token}: {error:?}");
    }
    server.abort();
}
