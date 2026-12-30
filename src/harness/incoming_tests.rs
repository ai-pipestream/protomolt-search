//! What becomes of a server's port and of its calls when it is told to stop.

use std::io::ErrorKind;
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tonic::service::interceptor::InterceptedService;
use tonic::Code;

use super::nodelay_incoming;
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

/// The network of a writer goes away in the middle of its call. The writer comes back over
/// a new connection, and its next call goes through after some seconds, long before a ping
/// of the server.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_writer_that_comes_back_gets_past_its_dead_call() {
    use crate::http2::Keepalive;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let node = NodeServiceImpl::new(
        None,
        NodeConfig {
            analysis_addr: Some(crate::analyzer::NATIVE_ANALYSIS_BACKEND.into()),
            ..NodeConfig::default()
        },
    );
    let hour = Duration::from_secs(3600);
    let hour = Keepalive {
        interval: hour,
        timeout: hour,
    };
    let server = tokio::spawn(
        crate::http2::serving(tonic::transport::Server::builder(), hour)
            .add_service(NodeServiceImpl::into_server(node, 1 << 20))
            .serve_with_incoming(nodelay_incoming(listener)),
    );
    let client = || async { NodeServiceClient::connect(format!("http://{addr}")).await };

    let (socket, mut sockets) = mpsc::unbounded_channel();
    let connector = tower::service_fn(move |_: tonic::codegen::http::Uri| {
        let socket = socket.clone();
        async move {
            let tcp = TcpStream::connect(addr).await?;
            socket.send(std::os::fd::AsRawFd::as_raw_fd(&tcp)).unwrap();
            Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(tcp))
        }
    });
    let endpoint = tonic::transport::Endpoint::from_static("http://node");
    let channel = endpoint.connect_with_connector(connector).await.unwrap();
    let mut lost = NodeServiceClient::new(channel);
    let (rows, sent) = mpsc::channel(1);
    let call = tokio::spawn(async move { lost.add_documents(ReceiverStream::new(sent)).await });
    rows.send(row(0)).await.unwrap();
    let mut other = client().await.unwrap();
    let is_stored = async {
        while other
            .health(HealthRequest {})
            .await
            .unwrap()
            .get_ref()
            .bm25_docs
            == 0
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let is_stored = tokio::time::timeout(Duration::from_secs(60), is_stored).await;
    is_stored.expect("the first row is stored");
    crate::tcp_state::cut_off(&sockets.recv().await.unwrap());

    let written = async {
        let mut refusals = 0;
        loop {
            // Only what goes to the lost writer is cut off. What it had not seen confirmed
            // still comes from it, ever more rarely, and each time it counts as there. So
            // the writer comes anew for each try.
            let mut writer = client().await.unwrap();
            match writer.add_documents(tokio_stream::iter([row(1)])).await {
                Ok(answer) => return (answer.into_inner().total, refusals),
                Err(refused) => assert_eq!(refused.code(), Code::Aborted, "{refused}"),
            }
            refusals += 1;
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    };
    let written = tokio::time::timeout(Duration::from_secs(60), written).await;
    let (total, refusals) = written.expect("the dead call still has the shard");
    // Nothing of a refused call is stored.
    assert_eq!(total, 2);
    assert!(refusals > 0);
    drop(rows);
    call.abort();
    server.abort();
}
