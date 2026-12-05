//! Runtime bounds, truncated-sweep refusal, single-flight locking, corpus
//! mutation aborts, and post-sweep host-profile verification ordered via
//! `oneshot` barriers and paused Tokio clocks.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::dense_policy::local_host_profile;
use pipestream_search::harness::nodelay_incoming;
use pipestream_search::hnsw::HNSW;
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::node_service_server::{NodeService, NodeServiceServer};
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    DenseExecutionMode as Mode, DenseHostProfile, DensePrecisionRequest, GetVectorBackendRequest,
    GetVectorBackendResponse,
};
use pipestream_search::vector::VectorIndex;
use pipestream_search::MAX_MESSAGE_BYTES;
use tokio::sync::oneshot;
use tonic::codegen::{http, Service};
use tonic::{Code, Request, Response, Status};

use super::{auto_query, optimize_request, send_vectors, unit_vectors, NodeTask, DIM};

struct ArmedPark {
    target_call: usize,
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

#[derive(Default)]
struct CallGate {
    calls: AtomicUsize,
    armed: Mutex<Option<ArmedPark>>,
}

impl CallGate {
    fn arm(&self, target_call: usize) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        self.calls.store(0, Ordering::SeqCst);
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        *self.armed.lock().unwrap() = Some(ArmedPark {
            target_call,
            entered: entered_tx,
            release: release_rx,
        });
        (entered_rx, release_tx)
    }

    fn take_if_matching(&self) -> Option<(oneshot::Sender<()>, oneshot::Receiver<()>)> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        let mut guard = self.armed.lock().unwrap();
        if guard.as_ref().is_some_and(|a| a.target_call == call) {
            let parked = guard.take().unwrap();
            Some((parked.entered, parked.release))
        } else {
            None
        }
    }
}

/// Wait for `sweep` to park on its armed gate. A sweep that ends without
/// reaching the gate fails the test here; waiting on the gate alone would
/// hang it.
async fn parked<T: std::fmt::Debug>(
    entered: oneshot::Receiver<()>,
    sweep: &mut tokio::task::JoinHandle<T>,
) {
    tokio::select! {
        biased;
        gate = entered => gate.expect("the armed gate went away"),
        ended = sweep => panic!("the sweep ended before it reached its gate: {ended:?}"),
    }
}

#[derive(Clone)]
struct InterceptedNode {
    node: NodeServiceImpl,
    host_override: Arc<Mutex<Option<DenseHostProfile>>>,
    fail_search: Arc<AtomicBool>,
    search_gate: Arc<CallGate>,
    term_gate: Arc<CallGate>,
}

impl tonic::server::NamedService for InterceptedNode {
    const NAME: &'static str =
        <NodeServiceServer<NodeServiceImpl> as tonic::server::NamedService>::NAME;
}

impl<B> Service<http::Request<B>> for InterceptedNode
where
    B: http_body::Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<tonic::codegen::StdError> + Send + 'static,
{
    type Response = http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let node = self.node.clone();
        let path = request.uri().path().to_string();
        if path.ends_with("/SearchShard") && self.fail_search.load(Ordering::SeqCst) {
            let mut host = local_host_profile();
            host.logical_cores += 16;
            *self.host_override.lock().unwrap() = Some(host);
            return Box::pin(async move {
                Ok(Status::unavailable("injected shard search failure").into_http())
            });
        }
        let host_override = self.host_override.lock().unwrap().clone();
        if path.ends_with("/GetVectorBackend") && host_override.is_some() {
            return Box::pin(override_backend(node, host_override, request));
        }
        let parked = if path.ends_with("/SearchShard") {
            self.search_gate.take_if_matching()
        } else if path.ends_with("/TermStats") {
            self.term_gate.take_if_matching()
        } else {
            None
        };
        let fut = NodeServiceServer::new(node)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES)
            .call(request);
        Box::pin(async move {
            if let Some((entered, release)) = parked {
                let _ = entered.send(());
                let _ = release.await;
            }
            fut.await
        })
    }
}

async fn override_backend<B>(
    node: NodeServiceImpl,
    host_override: Option<DenseHostProfile>,
    request: http::Request<B>,
) -> Result<http::Response<tonic::body::Body>, std::convert::Infallible>
where
    B: http_body::Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<tonic::codegen::StdError> + Send + 'static,
{
    struct Backend(NodeServiceImpl, Option<DenseHostProfile>);
    impl tonic::server::UnaryService<GetVectorBackendRequest> for Backend {
        type Response = GetVectorBackendResponse;
        type Future =
            Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send>>;
        fn call(&mut self, req: Request<GetVectorBackendRequest>) -> Self::Future {
            let node = self.0.clone();
            let host = self.1.clone();
            Box::pin(async move {
                let mut resp = node.get_vector_backend(req).await?;
                resp.get_mut().host = host;
                Ok(resp)
            })
        }
    }
    Ok(tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
        .unary(Backend(node, host_override), request)
        .await)
}

struct ControlledShard {
    addr: String,
    host_override: Arc<Mutex<Option<DenseHostProfile>>>,
    fail_search: Arc<AtomicBool>,
    search_gate: Arc<CallGate>,
    term_gate: Arc<CallGate>,
    handle: NodeTask,
}

async fn start_controlled_shard(seed: u64) -> ControlledShard {
    let index = VectorIndex::create(HNSW, DIM, 8).unwrap();
    let node = NodeServiceImpl::new(Some(index), NodeConfig::default());
    let host_override = Arc::new(Mutex::new(None));
    let fail_search = Arc::new(AtomicBool::new(false));
    let search_gate = Arc::new(CallGate::default());
    let term_gate = Arc::new(CallGate::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let svc = InterceptedNode {
        node,
        host_override: Arc::clone(&host_override),
        fail_search: Arc::clone(&fail_search),
        search_gate: Arc::clone(&search_gate),
        term_gate: Arc::clone(&term_gate),
    };
    let handle = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(nodelay_incoming(listener)),
    );
    send_vectors(&addr, unit_vectors(1_200, DIM, seed), DIM, true).await;
    ControlledShard {
        addr,
        host_override,
        fail_search,
        search_gate,
        term_gate,
        handle,
    }
}

#[tokio::test]
async fn max_runtime_ms_stops_waiting_on_a_parked_search_and_a_truncated_sweep_never_installs() {
    let shard = start_controlled_shard(0x0971_0041).await;
    let dir = std::env::temp_dir().join(format!("dense-opt-trunc-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("policy.binpb");
    let coordinator = CoordinatorServiceImpl::new(vec![shard.addr.clone()])
        .with_dense_execution_policy_at(path.clone(), None);

    // The clock is paused over real loopback gRPC. That holds because the
    // shard search runs under `spawn_blocking`, which keeps tokio from
    // auto-advancing a paused clock; a fixture that waited on its own thread
    // or channel would let the clock jump straight to the deadline.
    tokio::time::pause();

    // For 1 sample query at k=[10]: call 1 = warmup, call 2 = truth, call 3 = cell 1
    // (depth=10 Balanced), call 4 = cell 2 (depth=10 Fast). Park on call 4 so
    // exactly 1 cell has finished when max_runtime_ms expires with install=true.
    let (entered_after_one, _release_after_one) = shard.search_gate.arm(4);
    let c1 = coordinator.clone();
    let mut partial = optimize_request(true);
    partial.k = vec![10];
    partial.query_vectors = unit_vectors(1, DIM, 0x0971_0043);
    partial.max_runtime_ms = 5_000;
    let mut one_cell = tokio::spawn(async move {
        SearchService::optimize_dense_policy(&c1, Request::new(partial)).await
    });
    parked(entered_after_one, &mut one_cell).await;
    tokio::time::advance(Duration::from_millis(4_800)).await;
    let err = one_cell
        .await
        .unwrap()
        .expect_err("truncated sweep must never return Ok or install partial policy");
    assert_eq!(err.code(), Code::DeadlineExceeded, "{err}");
    assert!(
        err.message().contains("cells finished: 1,"),
        "error must name finished cell count: {err}"
    );
    assert!(
        !path.exists(),
        "truncated sweep with install=true must never write policy file"
    );

    let (entered_zero, _release_zero) = shard.search_gate.arm(1);
    let c0 = coordinator.clone();
    let mut short = optimize_request(false);
    short.max_runtime_ms = 60;
    let mut zero_cell = tokio::spawn(async move {
        SearchService::optimize_dense_policy(&c0, Request::new(short)).await
    });
    parked(entered_zero, &mut zero_cell).await;
    tokio::time::advance(Duration::from_millis(70)).await;
    let err = zero_cell.await.unwrap().unwrap_err();
    assert_eq!(err.code(), Code::DeadlineExceeded);
    assert!(err.message().contains("cells finished: 0,"), "{err}");

    tokio::time::resume();
    let auto = coordinator
        .query(Request::new(auto_query(
            10,
            DIM,
            DensePrecisionRequest::Auto,
        )))
        .await
        .unwrap()
        .into_inner()
        .dense_execution
        .unwrap();
    assert!(!auto.policy_qualified);
    assert_eq!(auto.resolved_mode, Mode::Exhaustive as i32);

    let _ = std::fs::remove_dir_all(dir);
    shard.handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_flight_and_mid_sweep_corpus_mutation_abort_without_installing() {
    let shard = start_controlled_shard(0x0971_0042).await;
    let dir = std::env::temp_dir().join(format!("dense-opt-abort-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("policy.binpb");
    let coordinator = CoordinatorServiceImpl::new(vec![shard.addr.clone()])
        .with_dense_execution_policy_at(path.clone(), None);

    // A named k that cannot be measured refuses the call; the k that fits
    // beside it is not measured alone.
    let mut bad_k = optimize_request(false);
    bad_k.k = vec![10, 99_999];
    let err = SearchService::optimize_dense_policy(&coordinator, Request::new(bad_k))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("requested k 99999"), "{err}");

    let (entered, release) = shard.term_gate.arm(3);
    let c1 = coordinator.clone();
    let mut slow_req = optimize_request(true);
    slow_req.k = vec![10];
    slow_req.query_vectors = unit_vectors(1, DIM, 0x0971_0055);
    let slow_clone = slow_req.clone();
    let mut first = tokio::spawn(async move {
        SearchService::optimize_dense_policy(&c1, Request::new(slow_clone)).await
    });
    parked(entered, &mut first).await;

    let second = SearchService::optimize_dense_policy(&coordinator, Request::new(slow_req))
        .await
        .unwrap_err();
    assert_eq!(second.code(), Code::Aborted);

    send_vectors(&shard.addr, unit_vectors(1, DIM, 0x0971_0077), DIM, true).await;
    let _ = release.send(());

    let mutated_err = first.await.unwrap().unwrap_err();
    assert_eq!(mutated_err.code(), Code::Aborted, "{mutated_err:?}");
    assert!(mutated_err
        .message()
        .contains("corpus mutated during sweep"));
    assert!(!path.exists(), "aborted sweep must never install policy");
    let _ = std::fs::remove_dir_all(dir);
    shard.handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mid_sweep_host_profile_drift_aborts_and_sweep_errors_are_not_masked() {
    let shard = start_controlled_shard(0x0971_0099).await;
    let dir = std::env::temp_dir().join(format!("dense-opt-host-drift-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("policy.binpb");
    let coordinator = CoordinatorServiceImpl::new(vec![shard.addr.clone()])
        .with_dense_execution_policy_at(path.clone(), None);
    let pre_identity = coordinator.live_dense_identity().await.unwrap();

    let (entered, release) = shard.search_gate.arm(2);
    let c1 = coordinator.clone();
    let mut req = optimize_request(true);
    req.k = vec![10];
    req.query_vectors = unit_vectors(1, DIM, 0x0971_00AA);
    let mut in_flight =
        tokio::spawn(
            async move { SearchService::optimize_dense_policy(&c1, Request::new(req)).await },
        );
    parked(entered, &mut in_flight).await;
    let mut drifted_host = local_host_profile();
    drifted_host.logical_cores += 8;
    *shard.host_override.lock().unwrap() = Some(drifted_host);
    let _ = release.send(());

    let err = in_flight.await.unwrap().unwrap_err();
    assert_eq!(err.code(), Code::Aborted);
    assert!(err.message().contains("host profile"), "{err}");
    assert_eq!(
        coordinator.live_dense_identity().await.unwrap(),
        pre_identity,
        "LiveIdentity stayed unchanged so only explicit host recheck caught drift"
    );
    assert!(!path.exists(), "host drift must discard sweep evidence");

    *shard.host_override.lock().unwrap() = None;
    shard.fail_search.store(true, Ordering::SeqCst);
    let mut fail_req = optimize_request(false);
    fail_req.k = vec![10];
    fail_req.query_vectors = unit_vectors(1, DIM, 0x0971_00BB);
    let err = SearchService::optimize_dense_policy(&coordinator, Request::new(fail_req))
        .await
        .unwrap_err();
    // The shard's own code and message, not a post-sweep ABORTED over them.
    assert_eq!(err.code(), Code::Unavailable, "{err}");
    assert!(
        err.message().contains("injected shard search failure"),
        "{err}"
    );
    let _ = std::fs::remove_dir_all(dir);
    shard.handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hedge_delay_discards_a_sweep_under_way_and_refuses_the_next_before_it_searches() {
    let shard = start_controlled_shard(0x0971_00C1).await;
    let dir = std::env::temp_dir().join(format!("dense-opt-hedge-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("policy.binpb");
    // A replica without a hedge delay only takes over when its primary
    // fails, so the sweep starts.
    let coordinator = CoordinatorServiceImpl::new(vec![shard.addr.clone()])
        .with_replicas(vec![Some(shard.addr.clone())])
        .with_dense_execution_policy_at(path.clone(), None);

    let (entered, release) = shard.search_gate.arm(2);
    let c1 = coordinator.clone();
    let mut req = optimize_request(true);
    req.k = vec![10];
    req.query_vectors = unit_vectors(1, DIM, 0x0971_00C2);
    let mut in_flight =
        tokio::spawn(
            async move { SearchService::optimize_dense_policy(&c1, Request::new(req)).await },
        );
    parked(entered, &mut in_flight).await;
    coordinator.knobs().set("hedge_delay_ms", "50").unwrap();
    let _ = release.send(());

    // ABORTED, not FAILED_PRECONDITION: a precision pass skips itself on the
    // latter, and a sweep cut short that way would install as complete.
    let err = in_flight.await.unwrap().unwrap_err();
    assert_eq!(err.code(), Code::Aborted, "{err}");
    assert!(err.message().contains("hedges to replicas"), "{err}");
    assert!(!path.exists(), "a hedged sweep must never install");
    // The parked search was the sweep's second; no third one ran hedged.
    let searches = shard.search_gate.calls.load(Ordering::SeqCst);
    assert_eq!(searches, 2);

    let mut next = optimize_request(false);
    next.k = vec![10];
    let err = SearchService::optimize_dense_policy(&coordinator, Request::new(next))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
    assert!(err.message().contains("hedges to replicas"), "{err}");
    assert_eq!(shard.search_gate.calls.load(Ordering::SeqCst), searches);
    let _ = std::fs::remove_dir_all(dir);
    shard.handle.abort();
}
