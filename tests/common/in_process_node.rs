//! A node a coordinator reaches through a pipe in this process: the same
//! gRPC client and server as over a socket, without the socket.
//!
//! A paused clock moves on to the next timer once the runtime has nothing
//! left to do. A runtime that waits for a socket counts as having nothing to
//! do, so there the clock would run out a shard's timeout with the shard's
//! answer on its way. The two ends of a pipe wake each other inside the
//! runtime, and the clock stands still until every node that will answer
//! has answered.

use std::convert::Infallible;
use std::fmt::Debug;
use std::future::Future;
use std::time::Duration;

use hyper_util::rt::TokioIo;
use pipestream_search::http2::Channel;
use pipestream_search::link::NodeLink;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::body::Body;
use tonic::codegen::{http, Service};
use tonic::server::NamedService;
use tonic::transport::{Endpoint, Server, Uri};

/// Bytes a pipe holds before its writer waits for its reader.
const PIPE_BYTES: usize = 64 * 1024;

/// Serve `node` to whoever holds the returned link, over a new pipe for
/// each connection the link opens. Abort the returned task to stop it.
pub fn serve_in_process<S>(node: S) -> (NodeLink, JoinHandle<Result<(), tonic::transport::Error>>)
where
    S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>
        + NamedService
        + Clone
        + Send
        + Sync
        + 'static,
    S::Future: Send + 'static,
{
    let (opened, pipes) = tokio::sync::mpsc::unbounded_channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(node)
            .serve_with_incoming(UnboundedReceiverStream::new(pipes)),
    );
    let connector = tower::service_fn(move |_: Uri| {
        let (near, far) = tokio::io::duplex(PIPE_BYTES);
        let accepted = opened.send(Ok::<_, std::io::Error>(far));
        async move {
            match accepted {
                Ok(()) => Ok(TokioIo::new(near)),
                Err(_) => Err(std::io::Error::other("the node has stopped")),
            }
        }
    });
    let endpoint = Endpoint::from_static("http://in-process.invalid");
    let channel = Channel::over(endpoint, connector);
    (NodeLink::remote(channel), server)
}

/// What `call` came to, having waited `wait_ms` in all. Only on a paused
/// clock, where work takes no time and just the waits count.
pub async fn after<T>(wait_ms: u32, call: impl Future<Output = T>) -> T {
    let asked = tokio::time::Instant::now();
    let answer = call.await;
    assert_eq!(asked.elapsed().as_millis(), u128::from(wait_ms));
    answer
}

/// What `call` came to, when it waits out `timeout` for a peer that says
/// nothing, in a test some of whose peers are behind sockets. The clock runs
/// until `asked` says that the silent peer has the call; then it is paused
/// and the timeout runs out at once. So `timeout` can leave everything
/// before that call all the time it needs without making the test wait.
/// Only on a current-thread runtime.
pub async fn timed_out<T: Debug>(
    timeout: Duration,
    asked: impl Future<Output = ()>,
    call: impl Future<Output = T>,
) -> T {
    let started = tokio::time::Instant::now();
    tokio::pin!(call);
    tokio::select! {
        early = &mut call => panic!("ended before the silent peer was asked: {early:?}"),
        () = asked => {}
    }
    runs_out(timeout, started, call).await
}

/// What `rest` came to: the rest of a call that has `timeout`, was made after
/// `started`, and has already asked a peer that says nothing. As in
/// [`timed_out`], the clock is paused and the timeout runs out at once.
pub async fn runs_out<T>(
    timeout: Duration,
    started: tokio::time::Instant,
    rest: impl Future<Output = T>,
) -> T {
    tokio::time::pause();
    let paused = tokio::time::Instant::now();
    let answer = rest.await;
    let after_pause = paused.elapsed();
    tokio::time::resume();
    let waited = started.elapsed();
    // The limit started before the pause, so on the paused clock no more than
    // `timeout` of it was left (and the millisecond a timer rounds up to).
    assert!(waited >= timeout, "waited {waited:?}");
    let most = timeout + Duration::from_millis(1);
    assert!(after_pause <= most, "waited {after_pause:?} once asked");
    answer
}

/// Run `cell` over each of `cells`, four at a time. Each has a clock of its own, which
/// runs only while nothing else is left to do: so a silent shard costs no time, and a
/// busy machine makes no answer late.
pub fn each_by_its_own_clock<C, F>(cells: &[C], cell: impl Fn(C) -> F + Sync)
where
    C: Copy + Sync,
    F: Future<Output = ()> + Send + 'static,
{
    let next = std::sync::atomic::AtomicUsize::new(0);
    let in_turn = || {
        let mut failed = Vec::new();
        while let Some(it) = cells.get(next.fetch_add(1, std::sync::atomic::Ordering::Relaxed)) {
            let mut clock = tokio::runtime::Builder::new_current_thread();
            let clock = clock.enable_all().start_paused(true).build().unwrap();
            let ran = clock.block_on(async { tokio::spawn(cell(*it)).await });
            failed.extend(ran.err().map(|error| error.to_string()));
        }
        failed
    };
    let failed: Vec<String> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..4).map(|_| scope.spawn(in_turn)).collect();
        let done = threads.into_iter().map(|thread| thread.join().unwrap());
        done.flatten().collect()
    });
    assert!(failed.is_empty(), "{} cells: {failed:#?}", failed.len());
}
