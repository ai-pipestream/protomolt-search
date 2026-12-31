//! A node whose scan waits until the node has read all that the client sent. A floor
//! that follows the start of a scan can otherwise come when that is over, on a machine
//! that is short of processor time.

use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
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

/// The bytes of the request that a scan waits for, and who waits until the node has
/// read them. There is none while no scan is held.
type Awaited = Arc<Mutex<Option<(usize, Arc<Notify>)>>>;

/// A request that tells when the node asks for more than what was sent. It has done by
/// then what the messages before say.
struct Watched {
    body: Body,
    read: usize,
    awaited: Awaited,
}

impl http_body::Body for Watched {
    type Data = bytes::Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        if let Some((sent, all_read)) = &*self.awaited.lock().unwrap() {
            if self.read >= *sent {
                all_read.notify_one();
            }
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
    awaited: Awaited,
}

/// Keeps the only thread for blocking work busy until it ends.
struct Busy {
    until: std::sync::mpsc::Sender<()>,
    ends: Arc<AtomicBool>,
    /// The work that came next, before the scan: whether it began after the end.
    next: tokio::task::JoinHandle<bool>,
}

impl HeldNode {
    pub async fn serve(index: VectorIndex, config: NodeConfig) -> Self {
        let awaited = Awaited::default();
        let watched = Arc::clone(&awaited);
        let watch = tower::util::MapRequestLayer::new(move |request: http::Request<Body>| {
            let awaited = Arc::clone(&watched);
            request.map(|body| {
                Body::new(Watched {
                    body,
                    read: 0,
                    awaited,
                })
            })
        });
        let node = NodeServiceImpl::new(Some(index), config).into_server(MAX_MESSAGE_BYTES);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let served = Server::builder().layer(watch).add_service(node);
        tokio::spawn(served.serve_with_incoming(nodelay_incoming(listener)));
        Self { addr, awaited }
    }

    /// Run `call`, which sends `requests`, and let its scan begin once the node has
    /// read them all.
    ///
    /// # Panics
    ///
    /// If the test doesn't run in [`runtime`], where a scan has only one thread, or if
    /// another thread took up work before the node has read all.
    pub async fn scan_after<T>(
        &self,
        requests: &[SearchShardRequest],
        call: impl std::future::Future<Output = T>,
    ) -> T {
        let sent = requests.iter().map(|it| PREFIX + it.encoded_len()).sum();
        let all_read = Arc::new(Notify::new());
        let busy = Busy::now().await;
        *self.awaited.lock().unwrap() = Some((sent, Arc::clone(&all_read)));
        let read = async {
            let limit = Duration::from_secs(60);
            let read = tokio::time::timeout(limit, all_read.notified()).await;
            read.expect("the node reads the whole request while its scan waits");
            *self.awaited.lock().unwrap() = None;
            busy.end().await;
        };
        tokio::join!(call, read).0
    }
}

impl Busy {
    async fn now() -> Self {
        let (until, ended) = std::sync::mpsc::channel();
        let (begins, begun) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            let thread = std::thread::current();
            begins.send(thread.name() == Some(ONLY_THREAD)).unwrap();
            let _ = ended.recv();
        });
        let is_the_only_one = begun.await.unwrap();
        assert!(
            is_the_only_one,
            "the test has to run in `held_scan::runtime`"
        );
        let ends = Arc::<AtomicBool>::default();
        let has_ended = Arc::clone(&ends);
        let next = tokio::task::spawn_blocking(move || has_ended.load(Ordering::SeqCst));
        Self { until, ends, next }
    }

    async fn end(self) {
        self.ends.store(true, Ordering::SeqCst);
        drop(self.until);
        let has_waited = self.next.await.unwrap();
        assert!(has_waited, "another thread was there for the scan");
    }
}

/// The name of the threads of [`runtime`].
const ONLY_THREAD: &str = "one-scan-thread";

/// One thread for blocking work, and so for scans.
pub fn runtime() -> tokio::runtime::Runtime {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    let runtime = runtime.worker_threads(2).max_blocking_threads(1);
    let runtime = runtime.thread_name(ONLY_THREAD).enable_all();
    runtime.build().unwrap()
}
