//! A routed write whose shard stores its part and loses the connection before it answers.

use super::busy_shard::documents_of;
use super::replication_and_routing::{routed_bind, RoutedPair, FIRST_IDS};
use super::*;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::node_service_server::NodeServiceServer;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tonic::body::Body;
use tonic::codegen::http;
use tonic::server::NamedService;
use tonic::transport::Channel;
use tower::ServiceExt;

/// The node behind `node`. It answers the first `lost` mapped writes, and the line of the
/// caller ends before the answer gets there.
#[derive(Clone)]
struct LosesAnswers {
    node: Channel,
    lost: u64,
    writes: Arc<AtomicU64>,
    line: watch::Sender<()>,
}

impl NamedService for LosesAnswers {
    const NAME: &'static str = <NodeServiceServer<NodeServiceImpl> as NamedService>::NAME;
}

impl tower::Service<http::Request<Body>> for LosesAnswers {
    type Response = http::Response<Body>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let way = self.clone();
        Box::pin(async move {
            let is_write = request.uri().path().ends_with("/IngestMapped");
            let answer = way.node.oneshot(request).await.expect("the node answers");
            if is_write && way.writes.fetch_add(1, SeqCst) < way.lost {
                way.line.send_replace(());
                std::future::pending::<()>().await;
            }
            Ok(answer)
        })
    }
}

/// Serve `node` behind [`LosesAnswers`]. Also counts the mapped writes that reach it.
async fn loses_answers(node: &str, lost: u64) -> (String, Arc<AtomicU64>) {
    let (addr, writes, _) = behind_a_line(node, lost).await;
    (addr, writes)
}

/// [`loses_answers`], and what takes new connections until it is aborted.
async fn behind_a_line(node: &str, lost: u64) -> (String, Arc<AtomicU64>, Line) {
    let node = Channel::from_shared(node.to_string()).unwrap();
    let writes = Arc::new(AtomicU64::new(0));
    let line = watch::Sender::new(());
    let ends_it = line.clone();
    let behind = LosesAnswers {
        node: node.connect().await.unwrap(),
        lost,
        writes: Arc::clone(&writes),
        line: line.clone(),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let inner = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(behind)
            .serve_with_incoming(pipestream_search::harness::nodelay_incoming(listener)),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let takes = tokio::spawn(async move {
        loop {
            let (mut near, _) = listener.accept().await.unwrap();
            let mut ends = line.subscribe();
            tokio::spawn(async move {
                let mut far = TcpStream::connect(inner).await.unwrap();
                tokio::select! {
                    _ = tokio::io::copy_bidirectional(&mut near, &mut far) => {}
                    _ = ends.changed() => {}
                }
            });
        }
    });
    let line = Line { takes, ends_it };
    (addr, writes, line)
}

struct Line {
    takes: tokio::task::JoinHandle<()>,
    ends_it: watch::Sender<()>,
}

impl Line {
    /// Nobody can connect any more, and the connections that are there end.
    async fn cut(self) {
        self.takes.abort();
        assert!(self.takes.await.unwrap_err().is_cancelled());
        self.ends_it.send_replace(());
    }
}

/// Two empty nodes with a log, and the analysis service that they use.
async fn logging_nodes(dir: &std::path::Path) -> (Vec<String>, String) {
    let (analysis, _mock) = start_mock_analysis().await;
    let _ = std::fs::remove_dir_all(dir);
    let mut nodes = Vec::new();
    for slot_offset in FIRST_IDS {
        let home = dir.join(slot_offset.to_string());
        std::fs::create_dir_all(&home).unwrap();
        let config = NodeConfig {
            slot_offset,
            index_path: Some(home.join("shard")),
            wal: true,
            ..case_node_config(analysis.clone())
        };
        let (addr, _server) = start_opened_node(config).await;
        seed_calibration(&addr).await;
        nodes.push(addr);
    }
    (nodes, analysis)
}

fn directory(name: &str) -> std::path::PathBuf {
    let name = format!("lost_answer_{name}_{}", std::process::id());
    std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name)
}

fn three_documents() -> Vec<RoutedIngestMappedRequest> {
    let document = |number: usize| RoutedIngestMappedRequest {
        payload: Some(routed_ingest_mapped_request::Payload::Document(
            RoutedMappedDocument {
                stable_key: format!("law.v1.Case/case-{number}").into_bytes(),
                document: doc(number).encode(),
            },
        )),
    };
    std::iter::once(routed_bind(10, bind()))
        .chain((0..3).map(document))
        .collect()
}

#[tokio::test]
async fn a_routed_write_stores_each_row_once_when_an_answer_is_lost() {
    let dir = directory("once");
    let (nodes, analysis) = logging_nodes(&dir).await;
    let (first, first_writes) = loses_answers(&nodes[0], 1).await;
    let (second, second_writes) = loses_answers(&nodes[1], 1).await;
    let mut pair = RoutedPair::over(vec![first, second], analysis).await;
    let write = tokio_stream::iter(three_documents());
    let written = pair.client.routed_ingest_mapped(write).await.unwrap();
    let written = written.into_inner();
    assert_eq!((written.added, written.already_stored), (0, 3));
    let shards = written.shards.len() as u64;
    assert_eq!(
        first_writes.load(SeqCst) + second_writes.load(SeqCst),
        2 * shards
    );
    let stored = documents_of(&nodes[0]).await + documents_of(&nodes[1]).await;
    assert_eq!(stored, 3);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// It goes out twice and no more. The answer does not say that nothing is stored.
#[tokio::test]
async fn a_routed_write_that_loses_its_answer_twice_fails() {
    let dir = directory("twice");
    let (nodes, analysis) = logging_nodes(&dir).await;
    let (first, first_writes) = loses_answers(&nodes[0], 2).await;
    let (second, second_writes) = loses_answers(&nodes[1], 2).await;
    let mut pair = RoutedPair::over(vec![first, second], analysis).await;
    let write = tokio_stream::iter(three_documents().into_iter().take(2));
    let refused = pair.client.routed_ingest_mapped(write).await.unwrap_err();
    assert_ne!(refused.code(), tonic::Code::Aborted, "{refused}");
    assert!(refused.message().contains("sent again"), "{refused}");
    assert_eq!(first_writes.load(SeqCst) + second_writes.load(SeqCst), 2);
    let stored = documents_of(&nodes[0]).await + documents_of(&nodes[1]).await;
    assert_eq!(stored, 1);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// No node has a row of it, so there is nothing to repeat, and its client can send it again.
#[tokio::test]
async fn a_routed_write_to_a_shard_that_nobody_reaches_goes_out_once() {
    let dir = directory("unreached");
    let (nodes, analysis) = logging_nodes(&dir).await;
    let (first, _, first_line) = behind_a_line(&nodes[0], 0).await;
    let (second, _, second_line) = behind_a_line(&nodes[1], 0).await;
    let mut pair = RoutedPair::over(vec![first, second], analysis).await;
    let write = || tokio_stream::iter(three_documents().into_iter().take(2));
    pair.client.routed_ingest_mapped(write()).await.unwrap();
    first_line.cut().await;
    second_line.cut().await;
    let refused = pair.client.routed_ingest_mapped(write()).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unavailable, "{refused}");
    assert!(!refused.message().contains("sent again"), "{refused}");
    let stored = documents_of(&nodes[0]).await + documents_of(&nodes[1]).await;
    assert_eq!(stored, 1);
    std::fs::remove_dir_all(&dir).unwrap();
}
