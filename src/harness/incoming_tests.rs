//! What becomes of a server's port and of its calls when it is told to stop.

use std::io::ErrorKind;
use std::time::Duration;

use hyper_util::rt::TokioIo;
use tokio::io::DuplexStream;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tonic::codegen::http::Uri;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Endpoint;
use tonic::Code;

use super::nodelay_incoming;
use crate::http2::Channel;
use crate::node::{NodeConfig, NodeServiceImpl};
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{AddDocumentsRequest, HealthRequest};

const ROWS: u64 = 20;

fn row(number: u64) -> AddDocumentsRequest {
    AddDocumentsRequest {
        text: format!("row {number}"),
        analysis: Some(crate::analyzer::body_spec()),
        ..Default::default()
    }
}

/// A server that stops takes nobody new and frees its port, though a child process
/// still has the socket, and it finishes the call that it is in the middle of.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_that_stops_frees_its_port_and_finishes_its_calls() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let node = NodeServiceImpl::new(
        None,
        NodeConfig {
            analysis_addr: Some(crate::analyzer::NATIVE_ANALYSIS_BACKEND.into()),
            ..NodeConfig::default()
        },
    );
    let (called, mut calls) = mpsc::unbounded_channel();
    let service = InterceptedService::new(
        NodeServiceImpl::into_server(node, 1 << 20),
        move |request| {
            called.send(()).unwrap();
            Ok(request)
        },
    );
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming_shutdown(nodelay_incoming(listener), async {
                stopped.await.unwrap();
            }),
    );
    let mut client = NodeServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let (rows, sent) = mpsc::channel(1);
    let call = tokio::spawn(async move { client.add_documents(ReceiverStream::new(sent)).await });
    rows.send(row(0)).await.unwrap();
    calls.recv().await.unwrap();

    let _shared = crate::test_support::share_listener(addr.port());
    stop.send(()).unwrap();
    // The port is free soon after the stop, or never while the copy is there.
    let free = async {
        while let Err(taken) = TcpListener::bind(addr).await {
            assert_eq!(taken.kind(), ErrorKind::AddrInUse);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let freed = tokio::time::timeout(Duration::from_secs(20), free).await;
    freed.expect("the port is free");
    let refused = TcpStream::connect(addr).await.unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::ConnectionRefused);
    assert!(!server.is_finished(), "a call is still running");

    for number in 1..ROWS {
        rows.send(row(number)).await.unwrap();
    }
    drop(rows);
    let answer = call.await.unwrap().unwrap().into_inner();
    assert_eq!(answer.added, ROWS);
    server.await.unwrap().unwrap();
}

/// A connection to `addr` that carries nothing any more once `cut`, and stays open: neither
/// end learns of it.
async fn line_to(
    addr: std::net::SocketAddr,
    mut cut: tokio::sync::watch::Receiver<bool>,
) -> std::io::Result<TokioIo<DuplexStream>> {
    let (near, mut middle) = tokio::io::duplex(64 * 1024);
    let mut far = TcpStream::connect(addr).await?;
    tokio::spawn(async move {
        tokio::select! {
            // The cut first: what the writer sends after it must not get through.
            biased;
            _ = cut.wait_for(|cut| *cut) => {}
            _ = tokio::io::copy_bidirectional(&mut middle, &mut far) => return,
        }
        std::future::pending::<()>().await;
    });
    Ok(TokioIo::new(near))
}

/// A node that takes rows, and its server.
async fn writable_node() -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let node = NodeServiceImpl::new(
        None,
        NodeConfig {
            analysis_addr: Some(crate::analyzer::NATIVE_ANALYSIS_BACKEND.into()),
            ..NodeConfig::default()
        },
    );
    let server = tonic::transport::Server::builder()
        .add_service(NodeServiceImpl::into_server(node, 1 << 20))
        .serve_with_incoming(nodelay_incoming(listener));
    (addr, tokio::spawn(async move { server.await.unwrap() }))
}

/// The network of a writer goes away in the middle of its call. The writer gives the call up
/// and begins the next one over another connection, which goes through at once. The node has
/// noticed nothing, so another writer is still kept out before that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_writer_that_comes_back_gets_past_its_dead_call() {
    let (addr, server) = writable_node().await;
    let endpoint = || Endpoint::from_shared(format!("http://{addr}")).unwrap();
    let mut stranger = NodeServiceClient::new(endpoint().connect_lazy());

    let (cut, is_cut) = tokio::sync::watch::channel(false);
    let line = tower::service_fn(move |_: Uri| line_to(addr, is_cut.clone()));
    let mut lost = NodeServiceClient::new(Channel::over(endpoint(), line));
    let (rows, sent) = mpsc::channel(1);
    let call = tokio::spawn(async move { lost.add_documents(ReceiverStream::new(sent)).await });
    rows.send(row(0)).await.unwrap();
    let is_stored = async {
        loop {
            let health = stranger.health(HealthRequest {}).await.unwrap();
            if health.get_ref().bm25_docs == 1 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let is_stored = tokio::time::timeout(Duration::from_secs(60), is_stored).await;
    is_stored.expect("the first row is stored");
    cut.send(true).unwrap();
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());

    let write = || tokio_stream::iter([row(1)]);
    let refused = stranger.add_documents(write()).await.unwrap_err();
    assert_eq!(refused.code(), Code::Aborted);
    let channel = crate::http2::dialing(endpoint(), Duration::from_secs(20));
    let written = NodeServiceClient::new(channel).add_documents(write()).await;
    // The first row, and this one. Nothing of the refused call is stored.
    assert_eq!(written.unwrap().get_ref().total, 2);
    stranger.add_documents(write()).await.unwrap();
    drop(rows);
    server.abort();
}

/// A stream of `method` without rows, which stays open if it `waits`.
async fn stream(mut client: NodeServiceClient<Channel>, method: &str, waits: bool) -> Code {
    let answer = match method {
        "AddVectors" => {
            let (open, sent) = mpsc::channel(1);
            let _open = waits.then_some(open);
            client
                .add_vectors(ReceiverStream::new(sent))
                .await
                .map(drop)
        }
        "AddDocuments" => {
            let (open, sent) = mpsc::channel(1);
            let _open = waits.then_some(open);
            client
                .add_documents(ReceiverStream::new(sent))
                .await
                .map(drop)
        }
        _ => {
            let (open, sent) = mpsc::channel(1);
            let _open = waits.then_some(open);
            client
                .ingest_mapped(ReceiverStream::new(sent))
                .await
                .map(drop)
        }
    };
    answer.map_or_else(|refusal| refusal.code(), |()| Code::Ok)
}

/// Two calls of one process to a shard: the second is refused while the first is waited for,
/// and doesn't end it. Once the first is given up, the next one gets past it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_writer_ends_no_call_that_it_waits_for() {
    let (addr, server) = writable_node().await;
    let endpoint = || Endpoint::from_shared(format!("http://{addr}")).unwrap();
    for method in ["AddVectors", "AddDocuments", "IngestMapped"] {
        let (cut, is_cut) = tokio::sync::watch::channel(false);
        let line = tower::service_fn(move |_: Uri| line_to(addr, is_cut.clone()));
        let held = NodeServiceClient::new(Channel::over(endpoint(), line));
        // The stranger's own call may have the shard when this one comes.
        let call = tokio::spawn(async move {
            loop {
                let code = stream(held.clone(), method, true).await;
                if code != Code::Aborted {
                    return code;
                }
            }
        });
        let mut stranger = NodeServiceClient::new(endpoint().connect_lazy());
        let is_held = async {
            let empty = || tokio_stream::iter([]);
            while stranger.add_vectors(empty()).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let is_held = tokio::time::timeout(Duration::from_secs(60), is_held).await;
        is_held.expect("the shard has the call");

        let channel = crate::http2::dialing(endpoint(), Duration::from_secs(20));
        let next = || stream(NodeServiceClient::new(channel.clone()), method, false);
        for _ in 0..2 {
            assert_eq!(next().await, Code::Aborted, "{method}");
            assert!(!call.is_finished(), "{method}");
        }
        cut.send(true).unwrap();
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());
        assert_ne!(next().await, Code::Aborted, "{method}");
    }
    server.abort();
}
