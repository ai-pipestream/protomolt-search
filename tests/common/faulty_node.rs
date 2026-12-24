//! A node whose RPCs a test can make fail, hang or break by name. The
//! listener and the coordinator's pooled connection stay as they are: what
//! fails is the call, at most by a reset of its own stream, so a fault is
//! the same on every run.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use super::in_process_node::serve_in_process;
use pipestream_search::harness::nodelay_incoming;
use pipestream_search::link::NodeLink;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::{
    node_service_server::NodeServiceServer, search_shard_response, stream_search_request,
    FloorUpdate, SearchShardResponse, StreamSearchRequest,
};
use pipestream_search::MAX_MESSAGE_BYTES;
use prost::Message;
use tokio::task::JoinHandle;
use tonic::body::Body;
use tonic::codegen::{http, Service};
use tonic::{Code, Status};

#[derive(Clone)]
enum Fault {
    Refuse(Code),
    /// Refuse every call after this many of its RPC arrived.
    RefuseAfter(usize, Code),
    /// Refuse every call until this many of its RPC arrived.
    RefuseUntil(usize, Code),
    Hang,
    Break,
    FloorFirst(FloorFirst),
    FailAtEnd(Code),
    /// Pass the node's answer up to its first row batch, then fail.
    FailAfterRows(Code),
    /// Pass the call to the node this long after it arrives.
    SlowStart(std::time::Duration),
    /// Pass the call to the node and hold its answer back this long once
    /// it carries more than floors.
    SlowAnswer(std::time::Duration),
}

/// A `SearchShard` answer of one floor, sent once `calls` calls of that
/// RPC have arrived at the node behind `peer`, and then the call's end.
#[derive(Clone)]
struct FloorFirst {
    floor: f32,
    after: AfterFloor,
    peer: Faults,
    calls: usize,
}

/// How a [`FloorFirst`] answer ends after its floor.
#[derive(Clone)]
enum AfterFloor {
    Refuse(Code),
    /// Nothing more: the call stays open, as a slow node's does.
    Hang,
}

#[derive(Default)]
struct Plan {
    every_call: Option<Fault>,
    by_rpc: HashMap<&'static str, Fault>,
    calls: HashMap<String, usize>,
    windows: Vec<Option<u32>>,
    change: Option<Change>,
    restarted: Option<NodeServiceServer<NodeServiceImpl>>,
}

/// Work to finish before the call that brings the calls of `rpc` to `calls`
/// reaches the node.
struct Change {
    rpc: &'static str,
    calls: usize,
    work: Pin<Box<dyn Future<Output = ()> + Send>>,
}

/// What a test tells a [`serve_faulty`] node to do with the calls it gets.
#[derive(Clone, Default)]
pub struct Faults {
    plan: Arc<Mutex<Plan>>,
    arrived: Arc<tokio::sync::Notify>,
}

impl Faults {
    fn plan(&self) -> std::sync::MutexGuard<'_, Plan> {
        self.plan.lock().expect("fault plan poisoned")
    }

    /// Answer every `SearchShard` call with one floor of `floor` and then
    /// a failure with `code`, until [`Faults::heal`]. The answer leaves
    /// once `calls` calls of that RPC have arrived at the node `peer`
    /// counts for: the peer has been asked, but the floor may reach it too late.
    pub fn floor_then_refuse(&self, floor: f32, code: Code, peer: &Faults, calls: usize) {
        self.floor_first(floor, AfterFloor::Refuse(code), peer, calls);
    }

    /// Answer every `SearchShard` call with one floor of `floor` and then
    /// nothing more, until [`Faults::heal`]: a slow node whose floor is
    /// already out. The floor leaves as [`Faults::floor_then_refuse`]'s does.
    pub fn floor_then_hang(&self, floor: f32, peer: &Faults, calls: usize) {
        self.floor_first(floor, AfterFloor::Hang, peer, calls);
    }

    fn floor_first(&self, floor: f32, after: AfterFloor, peer: &Faults, calls: usize) {
        let fault = FloorFirst {
            floor,
            after,
            peer: peer.clone(),
            calls,
        };
        self.plan()
            .by_rpc
            .insert("SearchShard", Fault::FloorFirst(fault));
    }

    async fn wait_for_calls(&self, rpc: &str, calls: usize) {
        loop {
            let arrival = self.arrived.notified();
            if self.calls(rpc) >= calls {
                return;
            }
            arrival.await;
        }
    }

    /// Refuse every call with `code` until [`Faults::heal`].
    pub fn take_down(&self, code: Code) {
        self.plan().every_call = Some(Fault::Refuse(code));
    }

    /// Refuse every call of the RPC named `rpc` with `code` until
    /// [`Faults::heal`].
    pub fn refuse(&self, rpc: &'static str, code: Code) {
        self.plan().by_rpc.insert(rpc, Fault::Refuse(code));
    }

    /// Answer the next `answered` calls of the RPC named `rpc` and refuse
    /// every later one with `code`, until [`Faults::heal`].
    pub fn refuse_after(&self, rpc: &'static str, answered: usize, code: Code) {
        let mut plan = self.plan();
        let seen = plan.calls.get(rpc).copied().unwrap_or(0);
        let fault = Fault::RefuseAfter(seen + answered, code);
        plan.by_rpc.insert(rpc, fault);
    }

    /// Refuse the next `refused` calls of the RPC named `rpc` with `code`
    /// and answer every later one.
    pub fn refuse_next(&self, rpc: &'static str, refused: usize, code: Code) {
        let mut plan = self.plan();
        let seen = plan.calls.get(rpc).copied().unwrap_or(0);
        let fault = Fault::RefuseUntil(seen + refused, code);
        plan.by_rpc.insert(rpc, fault);
    }

    /// Run `change` to its end once `passed` more calls of the RPC named
    /// `rpc` have gone to the node and before the next one does.
    pub fn change_after(
        &self,
        rpc: &'static str,
        passed: usize,
        change: impl Future<Output = ()> + Send + 'static,
    ) {
        let mut plan = self.plan();
        let seen = plan.calls.get(rpc).copied().unwrap_or(0);
        plan.change = Some(Change {
            rpc,
            calls: seen + passed + 1,
            work: Box::pin(change),
        });
    }

    /// Whether every change asked for has been made.
    pub fn changed(&self) -> bool {
        self.plan().change.is_none()
    }

    /// Give every later call to `node`, at the same address: the node that
    /// answered so far is gone, and another came back in its place.
    pub fn restart_as(&self, node: NodeServiceImpl) {
        let server = NodeServiceImpl::into_server(node, MAX_MESSAGE_BYTES);
        self.plan().restarted = Some(server);
    }

    /// The change due before the call of `rpc` that just arrived.
    fn due(&self, rpc: &str) -> Option<Change> {
        let mut plan = self.plan();
        let calls = plan.calls.get(rpc).copied().unwrap_or(0);
        plan.change
            .take_if(|change| change.rpc == rpc && change.calls == calls)
    }

    /// Leave every call of the RPC named `rpc` unanswered until
    /// [`Faults::heal`]. A call already left unanswered stays so.
    pub fn hang(&self, rpc: &'static str) {
        self.plan().by_rpc.insert(rpc, Fault::Hang);
    }

    /// Break every call of the RPC named `rpc` in transit until
    /// [`Faults::heal`]: the answer starts and its stream is then reset, as
    /// when a node dies in the middle of a call. The caller gets no status
    /// from the node and makes its own of the reset.
    pub fn break_in_transit(&self, rpc: &'static str) {
        self.plan().by_rpc.insert(rpc, Fault::Break);
    }

    /// Pass every call of the RPC named `rpc` to the node and fail it with
    /// `code` in place of the node's own status, until [`Faults::heal`]:
    /// the answer arrives whole, and the call then fails as when the
    /// node's connection breaks after its last message.
    pub fn fail_at_end(&self, rpc: &'static str, code: Code) {
        self.plan().by_rpc.insert(rpc, Fault::FailAtEnd(code));
    }

    /// Pass every `StreamSearch` call to the node and fail it with `code`
    /// right after the first batch of rows it sends, until
    /// [`Faults::heal`]: a node that dies in the middle of its scan, once
    /// some of its rows have been merged and have raised the floor.
    pub fn fail_after_rows(&self, code: Code) {
        self.plan()
            .by_rpc
            .insert("StreamSearch", Fault::FailAfterRows(code));
    }

    /// Pass every call of the RPC named `rpc` to the node `delay` after it
    /// arrives, until [`Faults::heal`]: a node that is slow before its work.
    pub fn slow_start(&self, rpc: &'static str, delay: std::time::Duration) {
        self.plan().by_rpc.insert(rpc, Fault::SlowStart(delay));
    }

    /// Pass every call of the RPC named `rpc` to the node and hold back its
    /// first frame that carries more than floor updates by `delay`, until
    /// [`Faults::heal`]: a node whose work is done and whose floors are out,
    /// and whose answer is slow.
    pub fn slow_answer(&self, rpc: &'static str, delay: std::time::Duration) {
        self.plan().by_rpc.insert(rpc, Fault::SlowAnswer(delay));
    }

    /// Answer every call again.
    pub fn heal(&self) {
        let mut plan = self.plan();
        plan.every_call = None;
        plan.by_rpc.clear();
    }

    /// The identity window each `StreamSearch` call the node read opened
    /// with, in the order their first messages arrived: how long
    /// the call asked the node to hold its rows after its scan, or `None`
    /// for a call that asked for no identity exchange.
    pub fn windows(&self) -> Vec<Option<u32>> {
        self.plan().windows.clone()
    }

    /// `request` with its first message read for the identity window it
    /// opens with, which is recorded as the node takes the message.
    fn watch_window(&self, request: http::Request<Body>) -> http::Request<Body> {
        use http_body_util::BodyExt;
        let faults = self.clone();
        let mut first = true;
        request.map(|body| {
            Body::new(body.map_frame(move |frame| {
                if let Some(data) = frame.data_ref().filter(|_| first) {
                    first = false;
                    let window = opened_window(data);
                    faults.plan().windows.push(window);
                }
                frame
            }))
        })
    }

    /// How many calls of the RPC named `rpc` arrived, refused ones included.
    pub fn calls(&self, rpc: &str) -> usize {
        self.plan().calls.get(rpc).copied().unwrap_or(0)
    }

    fn arriving(&self, rpc: &str) -> Option<Fault> {
        let mut plan = self.plan();
        let calls = plan.calls.entry(rpc.to_string()).or_default();
        *calls += 1;
        let calls = *calls;
        let fault = plan.by_rpc.get(rpc).or(plan.every_call.as_ref()).cloned();
        drop(plan);
        self.arrived.notify_waiters();
        match fault {
            Some(Fault::RefuseAfter(answered, code)) => {
                (calls > answered).then_some(Fault::Refuse(code))
            }
            Some(Fault::RefuseUntil(refused, code)) => {
                (calls <= refused).then_some(Fault::Refuse(code))
            }
            fault => fault,
        }
    }
}

impl FloorFirst {
    /// The HTTP response of the answer: one message, then the trailers of
    /// a failed call or nothing at all.
    async fn answer(self) -> http::Response<Body> {
        use tokio_stream::StreamExt;
        self.peer.wait_for_calls("SearchShard", self.calls).await;
        let message = SearchShardResponse {
            payload: Some(search_shard_response::Payload::FloorUpdate(FloorUpdate {
                floor: self.floor,
            })),
        };
        let mut frame = vec![0u8];
        frame.extend((message.encoded_len() as u32).to_be_bytes());
        message.encode(&mut frame).expect("a Vec grows as needed");
        let floor = Ok::<_, Status>(http_body::Frame::data(bytes::Bytes::from(frame)));
        let body = match self.after {
            AfterFloor::Refuse(code) => {
                let frames = [floor, Ok(failed_trailers(code, FLOOR_THEN_REFUSED))];
                Body::new(http_body_util::StreamBody::new(tokio_stream::iter(frames)))
            }
            AfterFloor::Hang => {
                let frames = tokio_stream::iter([floor]).chain(tokio_stream::pending());
                Body::new(http_body_util::StreamBody::new(frames))
            }
        };
        http::Response::builder()
            .header("content-type", "application/grpc")
            .body(body)
            .expect("a static header is valid")
    }
}

/// The trailers of a call failed with `code` and `message`.
fn failed_trailers(code: Code, message: &'static str) -> http_body::Frame<bytes::Bytes> {
    let mut trailers = http::HeaderMap::new();
    trailers.insert("grpc-status", (code as i32).into());
    trailers.insert("grpc-message", http::HeaderValue::from_static(message));
    http_body::Frame::trailers(trailers)
}

/// `answer` with its trailers replaced by those of a call failed with
/// `code`.
fn failed_at_end(answer: http::Response<Body>, code: Code) -> http::Response<Body> {
    use http_body_util::BodyExt;
    answer.map(|body| {
        let failed = body.map_frame(move |frame| match frame.into_trailers() {
            Ok(_) => failed_trailers(code, FAILED_AT_END),
            Err(frame) => frame,
        });
        Body::new(failed)
    })
}

/// `answer` with everything after its leading floor updates held back by
/// `delay`: the floors go out as the node sends them, and the rest of the
/// answer waits, though the node sent it in the same frame.
fn slow_answer(answer: http::Response<Body>, delay: std::time::Duration) -> http::Response<Body> {
    use http_body_util::BodyExt;
    answer.map(|mut body| {
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tokio::spawn(async move {
            let mut held = false;
            while let Some(frame) = body.frame().await {
                let frame = match frame.map(http_body::Frame::into_data) {
                    Ok(Ok(data)) if !held && leading_floors(&data) < data.len() => {
                        held = true;
                        let floors = leading_floors(&data);
                        let sent = Ok(http_body::Frame::data(data.slice(..floors)));
                        if floors > 0 && tx.send(sent).await.is_err() {
                            return;
                        }
                        tokio::time::sleep(delay).await;
                        Ok(http_body::Frame::data(data.slice(floors..)))
                    }
                    Ok(Ok(data)) => Ok(http_body::Frame::data(data)),
                    Ok(Err(frame)) => Ok(frame),
                    Err(error) => Err(error),
                };
                if tx.send(frame).await.is_err() {
                    return;
                }
            }
        });
        let frames = tokio_stream::wrappers::ReceiverStream::new(rx);
        Body::new(http_body_util::StreamBody::new(frames))
    })
}

/// How many bytes of whole `SearchShard` floor updates `frame` opens with.
fn leading_floors(frame: &[u8]) -> usize {
    let mut at = 0;
    while let Some(prefix) = frame.get(at + 1..at + 5) {
        let end = at + 5 + u32::from_be_bytes(prefix.try_into().expect("4 bytes")) as usize;
        let message = frame.get(at + 5..end);
        let floor = message
            .and_then(|message| SearchShardResponse::decode(message).ok())
            .is_some_and(|answer| {
                matches!(
                    answer.payload,
                    Some(search_shard_response::Payload::FloorUpdate(_))
                )
            });
        if !floor {
            break;
        }
        at = end;
    }
    at
}

/// The identity window of the `Start` that `frame`, the first frame of a
/// `StreamSearch` call, carries whole, whatever follows it in the frame.
fn opened_window(frame: &[u8]) -> Option<u32> {
    let prefix: [u8; 4] = frame[1..5].try_into().expect("a 5-byte prefix");
    let end = 5 + u32::from_be_bytes(prefix) as usize;
    let message = frame
        .get(5..end)
        .expect("the whole Start in the first frame");
    let request = StreamSearchRequest::decode(message).expect("a Start");
    let Some(stream_search_request::Payload::Start(start)) = request.payload else {
        panic!("a StreamSearch call opens with its Start");
    };
    start.identity_limits.map(|limits| limits.timeout_ms)
}

/// The start of an answer whose body fails before any message or trailer,
/// which makes the server reset the call's stream.
fn broken_answer() -> http::Response<Body> {
    let broken = Status::internal("the answer broke in transit");
    let frames = [Err::<http_body::Frame<bytes::Bytes>, Status>(broken)];
    let body = http_body_util::StreamBody::new(tokio_stream::iter(frames));
    http::Response::builder()
        .header("content-type", "application/grpc")
        .body(Body::new(body))
        .expect("a static header is valid")
}

/// The error text of a call [`Faults::floor_then_refuse`] failed.
pub const FLOOR_THEN_REFUSED: &str = "refused-after-a-floor-by-the-test";

/// The error text of a call [`Faults::fail_at_end`] failed.
pub const FAILED_AT_END: &str = "failed-after-its-answer-by-the-test";

/// The error text of a call [`Faults::fail_after_rows`] failed.
pub const FAILED_AFTER_ROWS: &str = "failed-after-its-first-rows-by-the-test";

/// `answer`, a `StreamSearch` answer, cut after its first row batch and
/// failed with `code`. Messages are forwarded whole however the node's
/// frames split them.
fn failed_after_rows(answer: http::Response<Body>, code: Code) -> http::Response<Body> {
    use http_body_util::BodyExt;
    use pipestream_search::pb::{stream_search_response, StreamSearchResponse};
    answer.map(|mut body| {
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tokio::spawn(async move {
            let mut pending = bytes::BytesMut::new();
            while let Some(frame) = body.frame().await {
                let data = match frame.map(http_body::Frame::into_data) {
                    Ok(Ok(data)) => data,
                    // The node's own trailers: it ended before any row.
                    Ok(Err(_)) => break,
                    Err(error) => {
                        let _ = tx.send(Err(error)).await;
                        return;
                    }
                };
                pending.extend_from_slice(&data);
                while let Some(prefix) = pending.get(1..5) {
                    let len = u32::from_be_bytes(prefix.try_into().expect("4 bytes")) as usize;
                    if pending.len() < 5 + len {
                        break;
                    }
                    let message = pending.split_to(5 + len).freeze();
                    let rows = StreamSearchResponse::decode(&message[5..]).is_ok_and(|answer| {
                        matches!(
                            answer.payload,
                            Some(stream_search_response::Payload::Batch(_))
                        )
                    });
                    if tx.send(Ok(http_body::Frame::data(message))).await.is_err() {
                        return;
                    }
                    if rows {
                        let _ = tx.send(Ok(failed_trailers(code, FAILED_AFTER_ROWS))).await;
                        return;
                    }
                }
            }
            let _ = tx.send(Ok(failed_trailers(code, FAILED_AFTER_ROWS))).await;
        });
        let frames = tokio_stream::wrappers::ReceiverStream::new(rx);
        Body::new(http_body_util::StreamBody::new(frames))
    })
}

#[derive(Clone)]
struct Faulty<S> {
    node: S,
    faults: Faults,
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for Faulty<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> Service<http::Request<Body>> for Faulty<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(
        &mut self,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.node.poll_ready(context)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let rpc = request.uri().path().rsplit('/').next().unwrap_or_default();
        let rpc = rpc.to_string();
        let request = match rpc.as_str() {
            "StreamSearch" => self.faults.watch_window(request),
            _ => request,
        };
        match self.faults.arriving(&rpc) {
            Some(
                Fault::Refuse(code) | Fault::RefuseAfter(_, code) | Fault::RefuseUntil(_, code),
            ) => {
                let refused = Status::new(code, format!("{rpc} refused by the test"));
                Box::pin(async move { Ok(refused.into_http()) })
            }
            Some(Fault::Hang) => Box::pin(std::future::pending()),
            Some(Fault::Break) => Box::pin(async { Ok(broken_answer()) }),
            Some(Fault::FloorFirst(fault)) => Box::pin(async move { Ok(fault.answer().await) }),
            Some(Fault::FailAtEnd(code)) => {
                let answer = self.node.call(request);
                Box::pin(async move { Ok(failed_at_end(answer.await?, code)) })
            }
            Some(Fault::FailAfterRows(code)) => {
                let answer = self.node.call(request);
                Box::pin(async move { Ok(failed_after_rows(answer.await?, code)) })
            }
            Some(Fault::SlowStart(delay)) => {
                let answer = self.node.call(request);
                Box::pin(async move {
                    tokio::time::sleep(delay).await;
                    answer.await
                })
            }
            Some(Fault::SlowAnswer(delay)) => {
                let answer = self.node.call(request);
                Box::pin(async move { Ok(slow_answer(answer.await?, delay)) })
            }
            None => {
                let (faults, mut node) = (self.faults.clone(), self.node.clone());
                let change = faults.due(&rpc);
                Box::pin(async move {
                    if let Some(change) = change {
                        change.work.await;
                    }
                    let restarted = faults.plan().restarted.clone();
                    match restarted {
                        Some(mut restarted) => match restarted.call(request).await {
                            Ok(answer) => Ok(answer),
                            Err(never) => match never {},
                        },
                        None => node.call(request).await,
                    }
                })
            }
        }
    }
}

/// Serve `node` to whoever holds the returned link, with `faults` deciding
/// which calls it answers.
pub fn serve_faulty_in_process(
    node: NodeServiceImpl,
    faults: Faults,
) -> (NodeLink, JoinHandle<Result<(), tonic::transport::Error>>) {
    let node = NodeServiceImpl::into_server(node, MAX_MESSAGE_BYTES);
    serve_in_process(Faulty { node, faults })
}

/// Serve `node` on 127.0.0.1:0 with `faults` deciding which calls it
/// answers. Returns its `http://` address and the server task.
pub async fn serve_faulty(
    node: NodeServiceImpl,
    faults: Faults,
) -> (String, JoinHandle<Result<(), tonic::transport::Error>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    node.spawn_floor_listener(addr);
    let service = Faulty {
        node: NodeServiceImpl::into_server(node, MAX_MESSAGE_BYTES),
        faults,
    };
    let handle = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(nodelay_incoming(listener)),
    );
    (format!("http://{addr}"), handle)
}
