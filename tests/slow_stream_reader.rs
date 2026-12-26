//! A shard goes on serving while a client does not read its stream: the scan
//! ends without waiting for the client, writes and other reads go through,
//! and the client still gets every row when it reads on. A client that stopped
//! reading for good is let go once others need the memory, and one whose
//! machine is gone at any rate.

use std::time::Duration;

use pipestream_search::exact_vectors::ExactVectorStore;
use pipestream_search::harness::{
    fit_calibration, nodelay_incoming, seeded_index, serve_node, stated_embedding, unit_vectors,
    TEST_MODEL,
};
use pipestream_search::http2::{serving, Keepalive};
use pipestream_search::node::{NodeConfig, NodeServiceImpl, StreamBacklog};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    stream_search_request, stream_search_response::Payload, DeleteDocumentsRequest, HealthRequest,
    QueryStatus, StartStreamSearch, StreamSearchRequest, StreamSearchResponse, StreamSearchSummary,
};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Code, Status, Streaming};

const DIM: usize = 8;
/// Enough rows for more than a hundred batches of either scan, of which a
/// connection takes a few that its client has not read.
const ROWS: usize = 1_000_000;
/// Bytes of one row in a batch.
const STRIDE: usize = 12;
/// Bounds waits that end at once when nothing waits for the reader.
const ANSWERS: Duration = Duration::from_secs(60);

fn shard(backlog: StreamBacklog) -> NodeServiceImpl {
    let rows = unit_vectors(ROWS, DIM, 7);
    let calibration = fit_calibration(DIM, 4, &rows[..DIM * 2000]);
    let mut index = seeded_index(DIM, 4, &calibration.0, &calibration.1);
    index.add(&rows, DIM).unwrap();
    index.prepare().unwrap();
    let config = NodeConfig {
        stream_backlog: backlog,
        ..stated_embedding(TEST_MODEL, DIM)
    };
    NodeServiceImpl::new(Some(index), config)
        .with_exact_vectors(Some(ExactVectorStore::from_values(DIM, rows).unwrap()))
        .unwrap()
}

/// A client whose connection takes little that it has not read.
async fn small_window(addr: &str) -> NodeServiceClient<Channel> {
    let endpoint = Endpoint::from_shared(addr.to_string())
        .unwrap()
        .initial_stream_window_size(65_535)
        .initial_connection_window_size(65_535);
    NodeServiceClient::new(endpoint.connect().await.unwrap())
}

/// A stream of every row of the shard, best or not, with its first batch read.
async fn open(
    addr: &str,
    exact_fp32_scan: bool,
) -> (
    mpsc::Sender<StreamSearchRequest>,
    Streaming<StreamSearchResponse>,
    usize,
) {
    let (requests, leg) = mpsc::channel(2);
    let start = StartStreamSearch {
        vector_field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        request_id: "slow".into(),
        vector: unit_vectors(1, DIM, 9),
        exact_fp32_scan,
        ..Default::default()
    };
    let start = StreamSearchRequest {
        payload: Some(stream_search_request::Payload::Start(start)),
    };
    requests.send(start).await.unwrap();
    let mut client = small_window(addr).await;
    let answer = client.stream_search(ReceiverStream::new(leg)).await;
    let mut stream = answer.unwrap().into_inner();
    let first = rows(&stream.message().await.unwrap().expect("a first batch"));
    (requests, stream, first)
}

fn rows(message: &StreamSearchResponse) -> usize {
    match &message.payload {
        Some(Payload::Batch(batch)) => batch.hits.len() / STRIDE,
        _ => 0,
    }
}

/// Read on to the end: the rows read, and the summary or the error.
async fn read_on(
    stream: &mut Streaming<StreamSearchResponse>,
) -> (usize, Result<StreamSearchSummary, Status>) {
    let (mut read, mut summary) = (0, Err(Status::internal("no summary")));
    loop {
        match stream.message().await {
            Ok(Some(message)) => {
                read += rows(&message);
                if let Some(Payload::Summary(done)) = message.payload {
                    summary = Ok(done);
                }
            }
            Ok(None) => return (read, summary),
            Err(status) => return (read, Err(status)),
        }
    }
}

/// Wait until the server let its one client go, which reads nothing.
async fn nothing_unread(backlog: &StreamBacklog) {
    tokio::time::timeout(ANSWERS, async {
        while backlog.used() > 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the server let the client go");
}

/// One delete and one health check, both of which need the shard's lock.
async fn write_and_read(addr: &str, document: u64) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let delete = DeleteDocumentsRequest {
        doc_ids: vec![document],
        ..Default::default()
    };
    tokio::time::timeout(ANSWERS, async {
        client.delete_documents(delete).await.unwrap();
        client.health(HealthRequest::default()).await.unwrap();
    })
    .await
    .expect("the shard serves others while a client does not read");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_does_not_read_holds_up_nobody_and_gets_every_row_later() {
    let backlog = StreamBacklog::default();
    let (addr, _server) = serve_node(shard(backlog.clone())).await;
    for (document, exact) in [(1, true), (2, false)] {
        let (_requests, mut stream, first) = open(&addr, exact).await;
        write_and_read(&addr, document).await;
        assert!(
            backlog.used() > 0,
            "exact {exact}: the rest waits in memory"
        );

        let (read, summary) = read_on(&mut stream).await;
        let summary = summary.unwrap_or_else(|error| panic!("exact {exact}: {error}"));
        assert_eq!(summary.status, QueryStatus::Success as i32, "{exact}");
        assert_eq!(summary.emitted, (first + read) as u64, "{exact}");
        // The scan began before its own delete and after the one before it.
        assert_eq!(first + read, ROWS + 1 - document as usize, "exact {exact}");
        assert_eq!(backlog.used(), 0, "exact {exact}: all of it was read");
    }
}

/// More waits for a client than there is room for, and it takes nothing for a
/// time. It is told why its stream ended, and the memory is free again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_stopped_reading_is_told_why_its_stream_ended() {
    let backlog = StreamBacklog::letting_go_after(256 * 1024, Duration::from_millis(200));
    let (addr, _server) = serve_node(shard(backlog.clone())).await;
    let (_requests, mut stalled, first) = open(&addr, true).await;
    write_and_read(&addr, 1).await;
    nothing_unread(&backlog).await;
    let (read, end) = read_on(&mut stalled).await;
    let error = end.expect_err("the shard kept more than it was allowed to");
    assert_eq!(error.code(), Code::ResourceExhausted, "{error}");
    assert!(first + read < ROWS, "the stream ended early");
    assert_eq!(backlog.used(), 0);
}

/// A listener that notices a dead client within 400 ms.
async fn serve_with_short_keepalive(node: NodeServiceImpl) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let mut server = serving(Server::builder(), Keepalive::from_millis(100, 300));
    let service = NodeServiceImpl::into_server(node, pipestream_search::MAX_MESSAGE_BYTES);
    let router = server.add_service(service);
    tokio::spawn(router.serve_with_incoming(nodelay_incoming(listener)));
    addr
}

/// A network path to `addr` that goes silent for good when the switch is
/// thrown: both connections stay open, and no byte passes, as when the
/// client's machine lost its power.
async fn breakable_path(addr: &str) -> (String, watch::Sender<bool>) {
    let target = addr.trim_start_matches("http://").to_string();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let path = format!("http://{}", listener.local_addr().unwrap());
    let (silence, mut silent) = watch::channel(false);
    tokio::spawn(async move {
        let (mut client, _) = listener.accept().await.unwrap();
        let mut server = TcpStream::connect(target).await.unwrap();
        let silenced = async { silent.wait_for(|silent| *silent).await.is_ok() };
        tokio::select! {
            _ = tokio::io::copy_bidirectional(&mut client, &mut server) => return,
            _ = silenced => {}
        }
        // Both connections stay open for as long as the test runs.
        std::future::pending::<()>().await;
    });
    (path, silence)
}

/// The keepalive tells a client that is alive and does not read from one that
/// is gone: the first keeps its stream, the second is let go with all that
/// waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_whose_machine_is_gone_is_let_go_and_one_that_only_pauses_is_not() {
    let backlog = StreamBacklog::default();
    let addr = serve_with_short_keepalive(shard(backlog.clone())).await;

    let (_requests, mut paused, first) = open(&addr, true).await;
    write_and_read(&addr, 1).await;
    // Ten pings pass, each with less time to answer it than the pause lasts.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (read, summary) = read_on(&mut paused).await;
    assert_eq!(summary.unwrap().status, QueryStatus::Success as i32);
    assert_eq!(first + read, ROWS);

    let (path, silence) = breakable_path(&addr).await;
    let (_requests, _dead, _) = open(&path, true).await;
    write_and_read(&addr, 2).await;
    assert!(backlog.used() > 0, "the rest waits for the client");
    silence.send(true).unwrap();
    nothing_unread(&backlog).await;
}
