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
    node_service_server::NodeServiceServer, search_shard_response, FloorUpdate,
    SearchShardResponse, StartStreamSearch,
};
use pipestream_search::MAX_MESSAGE_BYTES;
use prost::Message;
use tokio::task::JoinHandle;
use tonic::body::Body;
use tonic::codegen::{http, Service};
use tonic::{Code, Status};

mod answers;
use answers::{
    broken_answer, failed_after_rows, failed_at_end, failed_trailers, opening_start,
    rows_then_failed, slow_answer, stalled_after_rows, Cut,
};

#[derive(Clone)]
enum Fault {
    Refuse(Code),
    /// Refuse the call this long after it arrives.
    RefuseLate(std::time::Duration, Code),
    /// Refuse every call after this many of its RPC arrived.
    RefuseAfter(usize, Code),
    /// Refuse every call until this many of its RPC arrived.
    RefuseUntil(usize, Code),
    Hang,
    /// Pass the call to the node once the test heals it.
    Hold,
    Break,
    FloorFirst(FloorFirst),
    FailAtEnd(Code),
    /// Pass the node's answer up to its first row batch, then say nothing.
    StallAfterRows,
    /// Pass the node's answer up to its first row batch, then fail.
    FailAfterRows(Code),
    /// Pass a streamed call's rows on and fail it at the cut: at what certifies
    /// them, or right after a scan says its candidates are ready.
    RowsThenFail(Cut, Code),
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
    down_at: Option<(&'static str, Code)>,
    by_rpc: HashMap<&'static str, Fault>,
    calls: HashMap<String, usize>,
    starts: Vec<StartStreamSearch>,
    change: Option<Change>,
    restarted: Option<NodeServiceServer<NodeServiceImpl>>,
}

/// Work to finish before the call that brings the calls of `rpc`, or of any
/// RPC when it names none, to `calls` reaches the node.
struct Change {
    rpc: Option<&'static str>,
    calls: usize,
    work: Pin<Box<dyn Future<Output = ()> + Send>>,
}

/// What a test tells a [`serve_faulty`] node to do with the calls it gets.
#[derive(Clone, Default)]
pub struct Faults {
    plan: Arc<Mutex<Plan>>,
    arrived: Arc<tokio::sync::Notify>,
    healed: Arc<tokio::sync::Notify>,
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

    /// Wait until `calls` calls of the RPC named `rpc` have arrived.
    pub async fn wait_for_calls(&self, rpc: &str, calls: usize) {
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

    /// Accept every call and never answer it, until [`Faults::heal`]: a
    /// machine that stands still. A call already left unanswered stays so.
    pub fn freeze(&self) {
        self.plan().every_call = Some(Fault::Hang);
    }

    /// Refuse the first call of the RPC named `rpc` and every call of any
    /// RPC after it with `code`, until [`Faults::heal`]: a node that dies in
    /// the middle of a query and stays away.
    pub fn go_down_at(&self, rpc: &'static str, code: Code) {
        self.plan().down_at = Some((rpc, code));
    }

    /// Refuse every call of the RPC named `rpc` with `code` until
    /// [`Faults::heal`].
    pub fn refuse(&self, rpc: &'static str, code: Code) {
        self.plan().by_rpc.insert(rpc, Fault::Refuse(code));
    }

    /// Refuse every call of the RPC named `rpc` with `code`, `delay` after it
    /// arrives, until [`Faults::heal`].
    pub fn refuse_late(&self, rpc: &'static str, delay: std::time::Duration, code: Code) {
        self.plan()
            .by_rpc
            .insert(rpc, Fault::RefuseLate(delay, code));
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
            rpc: Some(rpc),
            calls: seen + passed + 1,
            work: Box::pin(change),
        });
    }

    /// As [`Self::change_after`], counting the calls of every RPC together.
    pub fn change_after_any(
        &self,
        passed: usize,
        change: impl Future<Output = ()> + Send + 'static,
    ) {
        let mut plan = self.plan();
        plan.change = Some(Change {
            rpc: None,
            calls: plan.calls.values().sum::<usize>() + passed + 1,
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
        let all: usize = plan.calls.values().sum();
        plan.change.take_if(|change| match change.rpc {
            // Another call may have been counted since this one arrived.
            Some(named) => named == rpc && change.calls <= calls,
            None => change.calls <= all,
        })
    }

    /// Leave every call of the RPC named `rpc` unanswered until
    /// [`Faults::heal`]. A call already left unanswered stays so.
    pub fn hang(&self, rpc: &'static str) {
        self.plan().by_rpc.insert(rpc, Fault::Hang);
    }

    /// Hold every call of the RPC named `rpc` back from the node until
    /// [`Faults::heal`], which lets the held ones go on.
    pub fn hold(&self, rpc: &'static str) {
        self.plan().by_rpc.insert(rpc, Fault::Hold);
    }

    async fn let_go(&self, rpc: &str) {
        loop {
            let healed = self.healed.notified();
            if !matches!(self.plan().by_rpc.get(rpc), Some(Fault::Hold)) {
                return;
            }
            healed.await;
        }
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

    /// Pass every `StreamSearch` call to the node and send nothing after the
    /// first batch of rows it answers, until [`Faults::heal`]: a node that
    /// stops in the middle of its scan with the call still open.
    pub fn stall_after_rows(&self) {
        self.plan()
            .by_rpc
            .insert("StreamSearch", Fault::StallAfterRows);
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

    /// Pass the rows of every `StreamSearch` call on and fail the call with
    /// `code` in place of its first summary, until [`Faults::heal`]: a node
    /// that stops before it certifies the scan its rows came from.
    pub fn rows_then_fail(&self, code: Code) {
        let fault = Fault::RowsThenFail(Cut::BeforeSummary, code);
        self.plan().by_rpc.insert("StreamSearch", fault);
    }

    /// [`Faults::rows_then_fail`], but as soon as a scan that is to resolve
    /// candidates is certified.
    pub fn scan_then_fail(&self, code: Code) {
        let fault = Fault::RowsThenFail(Cut::AfterReady, code);
        self.plan().by_rpc.insert("StreamSearch", fault);
    }

    /// [`Faults::rows_then_fail`] for every `Bm25QueryStream` call.
    pub fn bm25_rows_then_fail(&self, code: Code) {
        let fault = Fault::RowsThenFail(Cut::BeforeSummary, code);
        self.plan().by_rpc.insert("Bm25QueryStream", fault);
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
        plan.down_at = None;
        plan.by_rpc.clear();
        drop(plan);
        self.healed.notify_waiters();
    }

    /// The identity window each `StreamSearch` call the node read opened
    /// with, in the order their first messages arrived: how long
    /// the call asked the node to hold its rows after its scan, or `None`
    /// for a call that asked for no identity exchange.
    pub fn windows(&self) -> Vec<Option<u32>> {
        let windows = |start: &StartStreamSearch| start.identity_limits.map(|l| l.timeout_ms);
        self.plan().starts.iter().map(windows).collect()
    }

    /// The `Start` each `StreamSearch` call opened with, in the order they
    /// arrived.
    pub fn starts(&self) -> Vec<StartStreamSearch> {
        self.plan().starts.clone()
    }

    /// `request` with its first message read for the `Start` it opens with,
    /// which is recorded as the node takes the message.
    fn watch_start(&self, request: http::Request<Body>) -> http::Request<Body> {
        use http_body_util::BodyExt;
        let faults = self.clone();
        let mut first = true;
        request.map(|body| {
            Body::new(body.map_frame(move |frame| {
                if let Some(data) = frame.data_ref().filter(|_| first) {
                    first = false;
                    let start = opening_start(data);
                    faults.plan().starts.push(start);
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
        if let Some((_, code)) = plan.down_at.filter(|(at, _)| *at == rpc) {
            plan.every_call = Some(Fault::Refuse(code));
        }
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

/// The error text of a call [`Faults::floor_then_refuse`] failed.
pub const FLOOR_THEN_REFUSED: &str = "refused-after-a-floor-by-the-test";

/// The error text of a call [`Faults::fail_at_end`] failed.
pub const FAILED_AT_END: &str = "failed-after-its-answer-by-the-test";

/// The error text of a call [`Faults::fail_after_rows`] or
/// [`Faults::rows_then_fail`] failed.
pub const FAILED_AFTER_ROWS: &str = "failed-after-its-rows-by-the-test";

#[derive(Clone)]
struct Faulty<S> {
    node: S,
    faults: Faults,
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for Faulty<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> Faulty<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>> + Send + 'static,
    S::Future: Send + 'static,
{
    /// The node's answer to `request`: that of the node that came back in
    /// its place, once one did.
    async fn pass(mut self, request: http::Request<Body>) -> Result<S::Response, S::Error> {
        let restarted = self.faults.plan().restarted.clone();
        match restarted {
            Some(mut restarted) => match restarted.call(request).await {
                Ok(answer) => Ok(answer),
                Err(never) => match never {},
            },
            None => self.node.call(request).await,
        }
    }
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
            "StreamSearch" => self.faults.watch_start(request),
            _ => request,
        };
        match self.faults.arriving(&rpc) {
            Some(
                Fault::Refuse(code) | Fault::RefuseAfter(_, code) | Fault::RefuseUntil(_, code),
            ) => {
                let refused = Status::new(code, format!("{rpc} refused by the test"));
                Box::pin(async move { Ok(refused.into_http()) })
            }
            Some(Fault::RefuseLate(delay, code)) => {
                let refused = Status::new(code, format!("{rpc} refused by the test"));
                Box::pin(async move {
                    tokio::time::sleep(delay).await;
                    Ok(refused.into_http())
                })
            }
            Some(Fault::Hang) => Box::pin(std::future::pending()),
            Some(Fault::Hold) => {
                let (faults, answer) = (self.faults.clone(), self.clone().pass(request));
                Box::pin(async move {
                    faults.let_go(&rpc).await;
                    answer.await
                })
            }
            Some(Fault::Break) => Box::pin(async { Ok(broken_answer()) }),
            Some(Fault::FloorFirst(fault)) => Box::pin(async move { Ok(fault.answer().await) }),
            Some(Fault::FailAtEnd(code)) => {
                let answer = self.clone().pass(request);
                Box::pin(async move { Ok(failed_at_end(answer.await?, code)) })
            }
            Some(Fault::StallAfterRows) => {
                let answer = self.clone().pass(request);
                Box::pin(async move { Ok(stalled_after_rows(answer.await?)) })
            }
            Some(Fault::FailAfterRows(code)) => {
                let answer = self.clone().pass(request);
                Box::pin(async move { Ok(failed_after_rows(answer.await?, code)) })
            }
            Some(Fault::RowsThenFail(cut, code)) => {
                let answer = self.clone().pass(request);
                Box::pin(async move { Ok(rows_then_failed((rpc, cut), answer.await?, code)) })
            }
            Some(Fault::SlowStart(delay)) => {
                let answer = self.clone().pass(request);
                Box::pin(async move {
                    tokio::time::sleep(delay).await;
                    answer.await
                })
            }
            Some(Fault::SlowAnswer(delay)) => {
                let answer = self.clone().pass(request);
                Box::pin(async move { Ok(slow_answer(answer.await?, delay)) })
            }
            None => {
                let node = self.clone();
                let change = node.faults.due(&rpc);
                Box::pin(async move {
                    if let Some(change) = change {
                        change.work.await;
                    }
                    node.pass(request).await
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
