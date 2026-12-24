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

use hyper_util::rt::TokioIo;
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
    let channel =
        Endpoint::from_static("http://in-process.invalid").connect_with_connector_lazy(connector);
    (NodeLink::remote(channel), server)
}
