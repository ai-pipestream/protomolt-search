//! A loopback shard whose RPCs a test parks, fails or rewrites, so a test
//! can order a sweep's calls against a fleet that changes under it.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pipestream_search::dense_policy::local_host_profile;
use pipestream_search::harness::nodelay_incoming;
use pipestream_search::hnsw::HNSW;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::node_service_server::{NodeService, NodeServiceServer};
use pipestream_search::pb::{DenseHostProfile, GetVectorBackendRequest, GetVectorBackendResponse};
use pipestream_search::vector::VectorIndex;
use pipestream_search::MAX_MESSAGE_BYTES;
use tokio::sync::{oneshot, watch};
use tonic::codegen::{http, Service};
use tonic::{Request, Response, Status};

use super::{send_vectors, unit_vectors, NodeTask, DIM};

struct ArmedPark {
    target_call: usize,
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

#[derive(Default)]
pub(crate) struct CallGate {
    pub(crate) calls: AtomicUsize,
    armed: Mutex<Option<ArmedPark>>,
}

impl CallGate {
    pub(crate) fn arm(&self, target_call: usize) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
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

/// The calls of a sweep that reached its shard: `looks` read a version, and
/// `backends` what the vector backend serves.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Arrived {
    searches: usize,
    looks: usize,
    backends: usize,
}

impl Arrived {
    /// What a sweep has sent once each of its `searches` has its questions out.
    /// The sweep profiles the fleet once. Each query then looks once, at the
    /// version and at the backend, and reads the backend again beside its scan.
    fn asked_for(searches: usize) -> Self {
        Self {
            searches,
            looks: searches,
            backends: 1 + 2 * searches,
        }
    }
}

/// Wait for `sweep` to park on its armed gate. A sweep that ends without
/// reaching the gate fails the test here; waiting on the gate alone would
/// hang it.
pub(crate) async fn parked<T: std::fmt::Debug>(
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
    withdrawn: Arc<Mutex<Option<&'static str>>>,
    fail_search: Arc<AtomicBool>,
    search_gate: Arc<CallGate>,
    term_gate: Arc<CallGate>,
    rescore_gate: Arc<CallGate>,
    arrived: Arc<watch::Sender<Arrived>>,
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
        let searches = path.ends_with("/SearchShard") || path.ends_with("/StreamSearch");
        // Read before the call counts: a test may change them once it does.
        let host_override = self.host_override.lock().unwrap().clone();
        let withdrawn = *self.withdrawn.lock().unwrap();
        self.arrived.send_modify(|arrived| {
            arrived.searches += usize::from(searches);
            arrived.looks += usize::from(path.ends_with("/TermStats"));
            arrived.backends += usize::from(path.ends_with("/GetVectorBackend"));
        });
        if searches && self.fail_search.load(Ordering::SeqCst) {
            let mut host = local_host_profile();
            host.logical_cores += 16;
            *self.host_override.lock().unwrap() = Some(host);
            return Box::pin(async move {
                Ok(Status::unavailable("injected shard search failure").into_http())
            });
        }
        if path.ends_with("/GetVectorBackend") && (host_override.is_some() || withdrawn.is_some()) {
            return Box::pin(override_backend(node, host_override, withdrawn, request));
        }
        let parked = if searches {
            self.search_gate.take_if_matching()
        } else if path.ends_with("/TermStats") {
            self.term_gate.take_if_matching()
        } else if path.ends_with("/ExactVectorRescore") {
            self.rescore_gate.take_if_matching()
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

/// Answer GetVectorBackend with the host profile replaced and the withdrawn
/// capability gone from the descriptor.
async fn override_backend<B>(
    node: NodeServiceImpl,
    host_override: Option<DenseHostProfile>,
    withdrawn: Option<&'static str>,
    request: http::Request<B>,
) -> Result<http::Response<tonic::body::Body>, std::convert::Infallible>
where
    B: http_body::Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<tonic::codegen::StdError> + Send + 'static,
{
    struct Backend(
        NodeServiceImpl,
        Option<DenseHostProfile>,
        Option<&'static str>,
    );
    impl tonic::server::UnaryService<GetVectorBackendRequest> for Backend {
        type Response = GetVectorBackendResponse;
        type Future =
            Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send>>;
        fn call(&mut self, req: Request<GetVectorBackendRequest>) -> Self::Future {
            let node = self.0.clone();
            let host = self.1.clone();
            let withdrawn = self.2;
            Box::pin(async move {
                let mut resp = node.get_vector_backend(req).await?;
                let backend = resp.get_mut();
                if host.is_some() {
                    backend.host = host;
                }
                if let (Some(gone), Some(descriptor)) = (withdrawn, backend.descriptor.as_mut()) {
                    descriptor.capabilities.retain(|cap| cap != gone);
                }
                Ok(resp)
            })
        }
    }
    Ok(tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
        .unary(Backend(node, host_override, withdrawn), request)
        .await)
}

pub(crate) struct ControlledShard {
    pub(crate) addr: String,
    pub(crate) host_override: Arc<Mutex<Option<DenseHostProfile>>>,
    /// A capability GetVectorBackend stops advertising while set.
    pub(crate) withdrawn: Arc<Mutex<Option<&'static str>>>,
    pub(crate) fail_search: Arc<AtomicBool>,
    pub(crate) search_gate: Arc<CallGate>,
    pub(crate) term_gate: Arc<CallGate>,
    pub(crate) rescore_gate: Arc<CallGate>,
    arrived: Arc<watch::Sender<Arrived>>,
    pub(crate) handle: NodeTask,
}

impl ControlledShard {
    /// Wait until every search of the shard's first sweep has its questions here
    /// too. A query searches while it asks the shard what it serves, so a parked
    /// search does not say that its query was told. While it is parked no later
    /// query asks, so what a test changes now is news to the next query alone.
    pub(crate) async fn every_search_has_asked(&self) {
        let mut arrived = self.arrived.subscribe();
        let expected = Arrived::asked_for(arrived.borrow().searches);
        let all = arrived
            .wait_for(|now| now.looks >= expected.looks && now.backends >= expected.backends);
        let all = tokio::time::timeout(Duration::from_secs(30), all).await;
        let now = all.map(|now| *now.expect("the shard holds the sender"));
        let now = now.unwrap_or_else(|_| *self.arrived.borrow());
        assert_eq!(now, expected, "the calls of the sweep up to its parked one");
    }
}

/// An HNSW shard of 1,200 flushed rows.
pub(crate) async fn start_controlled_shard(seed: u64) -> ControlledShard {
    let index = VectorIndex::create(HNSW, DIM, 8).unwrap();
    start_shard_with(index, unit_vectors(1_200, DIM, seed), DIM, true).await
}

/// A shard serving `index` loaded with `rows` of `dim` columns.
pub(crate) async fn start_shard_with(
    index: VectorIndex,
    rows: Vec<f32>,
    dim: usize,
    flush: bool,
) -> ControlledShard {
    let node = NodeServiceImpl::new(
        Some(index),
        pipestream_search::harness::stated_embedding(pipestream_search::harness::TEST_MODEL, dim),
    );
    let host_override = Arc::new(Mutex::new(None));
    let withdrawn = Arc::new(Mutex::new(None));
    let fail_search = Arc::new(AtomicBool::new(false));
    let search_gate = Arc::new(CallGate::default());
    let term_gate = Arc::new(CallGate::default());
    let rescore_gate = Arc::new(CallGate::default());
    let arrived = Arc::new(watch::Sender::new(Arrived::default()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let svc = InterceptedNode {
        node,
        host_override: Arc::clone(&host_override),
        withdrawn: Arc::clone(&withdrawn),
        fail_search: Arc::clone(&fail_search),
        search_gate: Arc::clone(&search_gate),
        term_gate: Arc::clone(&term_gate),
        rescore_gate: Arc::clone(&rescore_gate),
        arrived: Arc::clone(&arrived),
    };
    let handle = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(nodelay_incoming(listener)),
    );
    send_vectors(&addr, rows, dim, flush).await;
    ControlledShard {
        addr,
        host_override,
        withdrawn,
        fail_search,
        search_gate,
        term_gate,
        rescore_gate,
        arrived,
        handle,
    }
}
