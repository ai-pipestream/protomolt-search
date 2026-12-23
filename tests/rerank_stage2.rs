//! What the Stage-2 reranker, the Matryoshka tier rescore and the SPLADE
//! fan-out are handed, observed at the wire of the service they call, and
//! which field a SPLADE query may score.
#![cfg(feature = "net")]

mod common;
#[path = "rerank_stage2/fallback.rs"]
mod fallback;
#[path = "rerank_stage2/matryoshka.rs"]
mod matryoshka;
#[path = "rerank_stage2/reranker_text.rs"]
mod reranker_text;
#[path = "common/scratch.rs"]
mod scratch;
#[path = "rerank_stage2/splade_fanout.rs"]
mod splade_fanout;
#[path = "rerank_stage2/splade_fields.rs"]
mod splade_fields;
#[path = "rerank_stage2/tap.rs"]
mod tap;

use std::sync::Arc;

use tokio::task::JoinHandle;
use tonic::transport::{Error as TransportError, Server};

type ServerTask = JoinHandle<Result<(), TransportError>>;

/// Serve `service` on 127.0.0.1:0 and return its `http://` address.
async fn serve<S>(service: S) -> (String, ServerTask)
where
    S: tonic::codegen::Service<
            tonic::codegen::http::Request<tonic::body::Body>,
            Response = tonic::codegen::http::Response<tonic::body::Body>,
            Error = std::convert::Infallible,
        > + tonic::server::NamedService
        + Clone
        + Send
        + Sync
        + 'static,
    S::Future: Send + 'static,
{
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(
        Server::builder()
            .add_service(service)
            .serve_with_incoming(pipestream_search::harness::nodelay_incoming(listener)),
    );
    (addr, task)
}
