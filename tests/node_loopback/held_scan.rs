//! A node whose scan waits until the node has read all that the client sent. A floor
//! that follows the start of a scan can otherwise come when that is over, on a machine
//! that is short of processor time.

use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use pipestream_search::harness::nodelay_incoming;
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::SearchShardRequest;
use pipestream_search::vector::VectorIndex;
use pipestream_search::MAX_MESSAGE_BYTES;
use prost::Message;
use tokio::sync::Notify;
use tonic::body::Body;
use tonic::codegen::http;
use tonic::transport::Server;

/// What precedes each message on the wire.
const PREFIX: usize = 5;

/// How far a node has read a request, when it is to have read all of it.
#[derive(Default)]
struct Reads {
    sent: AtomicUsize,
    all: Notify,
}

/// A request that tells when the node asks for more than what was sent. It has done by
/// then what the messages before say.
struct Watched {
    body: Body,
    read: usize,
    reads: Arc<Reads>,
}

impl http_body::Body for Watched {
    type Data = bytes::Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        if self.read >= self.reads.sent.load(Ordering::SeqCst) {
            self.reads.all.notify_one();
        }
        let next = Pin::new(&mut self.body).poll_frame(cx);
        if let Poll::Ready(Some(Ok(frame))) = &next {
            self.read += frame.data_ref().map_or(0, bytes::Bytes::len);
        }
        next
    }
}

pub struct HeldNode {
    pub addr: String,
    reads: Arc<Reads>,
}

/// Keeps the only thread for blocking work busy until it is dropped.
struct Busy {
    _until: std::sync::mpsc::Sender<()>,
}

impl HeldNode {
    pub async fn serve(index: VectorIndex, config: NodeConfig) -> Self {
        let reads = Arc::<Reads>::default();
        let watched = Arc::clone(&reads);
        let watch = tower::util::MapRequestLayer::new(move |request: http::Request<Body>| {
            let reads = Arc::clone(&watched);
            request.map(|body| {
                Body::new(Watched {
                    body,
                    read: 0,
                    reads,
                })
            })
        });
        let node = NodeServiceImpl::new(Some(index), config).into_server(MAX_MESSAGE_BYTES);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let served = Server::builder().layer(watch).add_service(node);
        tokio::spawn(served.serve_with_incoming(nodelay_incoming(listener)));
        Self { addr, reads }
    }

    /// Run `call`, which sends `requests`, and let its scan begin once the node has
    /// read them all. The node has one thread for scans, as [`runtime`] gives it.
    pub async fn scan_after<T>(
        &self,
        requests: &[SearchShardRequest],
        call: impl std::future::Future<Output = T>,
    ) -> T {
        let sent = requests.iter().map(|it| PREFIX + it.encoded_len()).sum();
        self.reads.sent.store(sent, Ordering::SeqCst);
        let busy = Busy::now().await;
        let read = async {
            let limit = Duration::from_secs(60);
            let read = tokio::time::timeout(limit, self.reads.all.notified()).await;
            read.expect("the node reads the whole request while its scan waits");
            drop(busy);
        };
        tokio::join!(call, read).0
    }
}

impl Busy {
    async fn now() -> Self {
        let (until, ends) = std::sync::mpsc::channel();
        let (begins, begun) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            begins.send(()).unwrap();
            let _ = ends.recv();
        });
        begun.await.unwrap();
        Self { _until: until }
    }
}

/// One thread for blocking work, and so for scans.
pub fn runtime() -> tokio::runtime::Runtime {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    let runtime = runtime.worker_threads(2).max_blocking_threads(1);
    runtime.enable_all().build().unwrap()
}
