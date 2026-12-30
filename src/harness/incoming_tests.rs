//! What becomes of a server's port and of its calls when it is told to stop.

use std::io::ErrorKind;
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tonic::service::interceptor::InterceptedService;

use super::nodelay_incoming;
use crate::node::{NodeConfig, NodeServiceImpl};
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::AddDocumentsRequest;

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
