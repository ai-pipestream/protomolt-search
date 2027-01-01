//! A copy whose primary is lost in the middle of a catch-up round, and that takes clients
//! then. The round has brought documents, and not their vectors.

use std::ops::Range;
use std::task::{Context, Poll};

use tonic::body::Body;
use tonic::codegen::http::{Request, Response};
use tonic::codegen::{BoxFuture, Service};
use tonic::Code;

use super::live_fixture::{document, health, vector, Shard};
use super::open_row_tests::{add_row, whole_rows};
use super::{sync_once, sync_once_within, ReplicaCursor};
use crate::node::NodeServiceImpl;
use crate::pb::install_snapshot_from_request::Source;
use crate::pb::node_service_server::NodeServiceServer;
use crate::pb::{FlushRequest, InstallSnapshotFromRequest};

/// A node whose link breaks before the first call of which this is true arrives.
#[derive(Clone)]
struct LosesCalls(NodeServiceServer<NodeServiceImpl>, Breaks);

type Breaks = std::sync::Arc<dyn Fn(&str) -> bool + Send + Sync>;

impl tonic::server::NamedService for LosesCalls {
    const NAME: &'static str = "ai.protomolt.search.v1.NodeService";
}

impl Service<Request<Body>> for LosesCalls {
    type Response = Response<Body>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        if (self.1)(request.uri().path()) {
            let lost = tonic::Status::unavailable("the primary is lost").into_http();
            return Box::pin(std::future::ready(Ok(lost)));
        }
        Box::pin(self.0.call(request))
    }
}

type Link = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

/// `node` at another address, over a link that `breaks`.
async fn behind_a_bad_link(node: &NodeServiceImpl, breaks: Breaks) -> (String, Link) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let service = LosesCalls(NodeServiceServer::new(node.clone()), breaks);
    let server = tonic::transport::Server::builder().add_service(service);
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    (addr, tokio::spawn(server.serve_with_incoming(incoming)))
}

/// `node` at another address, which gets `calls` calls that bring rows or deletes, and
/// then no more, nor a flush.
pub(crate) async fn gets_only(calls: usize, node: &NodeServiceImpl) -> (String, Link) {
    let left = std::sync::Mutex::new(calls);
    let breaks = move |path: &str| {
        let brings = ["/AddDocuments", "/AddVectors", "/DeleteDocuments"];
        let brings = brings.iter().any(|it| path.ends_with(it));
        let mut left = left.lock().unwrap();
        let is_over = *left == 0;
        *left = left.saturating_sub(usize::from(brings));
        is_over && (brings || path.ends_with("/Flush"))
    };
    behind_a_bad_link(node, std::sync::Arc::new(breaks)).await
}

/// A round from the primary of `cursor` to `node` that ends before the first vectors.
pub(crate) async fn cut_off_round(cursor: &ReplicaCursor, node: &NodeServiceImpl) {
    round_without("/AddVectors", cursor, node).await;
}

/// One that ends before the first `call`.
async fn round_without(call: &'static str, cursor: &ReplicaCursor, node: &NodeServiceImpl) {
    let breaks = move |path: &str| path.ends_with(call);
    let (addr, server) = behind_a_bad_link(node, std::sync::Arc::new(breaks)).await;
    let turn = crate::replication::health_of(&addr, "copy", Default::default());
    let turn = Some(turn.await.unwrap().follow_turn).filter(|turn| *turn > 0);
    let through = ReplicaCursor {
        replica: addr,
        ..cursor.clone()
    };
    let cut = sync_once_within(&through, Default::default(), turn).await;
    assert!(cut.unwrap_err().contains("the primary is lost"));
    server.abort();
}

/// The first of the two calls of a client, for all its rows.
async fn add_documents(shard: &mut Shard, rows: Range<u64>) {
    let documents = rows
        .clone()
        .map(|row| document(format!("text of row {row}")));
    let added = shard
        .client
        .add_documents(tokio_stream::iter(documents.collect::<Vec<_>>()));
    let first_row = added.await.unwrap().into_inner().first_row.unwrap();
    shard.waiting.insert(rows.start, first_row);
}

/// Its second call.
async fn add_vectors(shard: &mut Shard, rows: Range<u64>) {
    let mut vectors: Vec<_> = rows.clone().map(vector).collect();
    vectors[0].first_row = shard.waiting.get(&rows.start).cloned();
    let added = shard.client.add_vectors(tokio_stream::iter(vectors)).await;
    added.unwrap();
}

fn from_the_start(primary: &Shard, copy: &Shard) -> ReplicaCursor {
    ReplicaCursor {
        primary: primary.addr.clone(),
        replica: copy.addr.clone(),
        wal_generation: 0,
        clock: 0,
        log_id: String::new(),
        log_earlier: Vec::new(),
    }
}

/// A primary with the rows 0 to 3, and its copy, which has row 0 and the documents of the
/// others.
async fn cut_off(name: &str) -> (Shard, Shard) {
    let mut primary = Shard::start(&format!("{name}-primary")).await;
    let copy = Shard::start(&format!("{name}-copy")).await;
    add_row(&mut primary, 0).await;
    let cursor = sync_once(&from_the_start(&primary, &copy)).await.unwrap();
    add_documents(&mut primary, 1..4).await;
    add_vectors(&mut primary, 1..4).await;
    cut_off_round(&cursor, &copy.node).await;
    let held = health(&copy).await;
    assert_eq!((held.num_vectors, held.document_slots), (1, 4));
    (primary, copy)
}

/// The copy becomes the primary, and `held` is what it had then.
async fn takes_over(copy: &Shard, held: (u64, u64, u64)) {
    copy.node.rows_restored().await.unwrap();
    let node = copy.node.clone();
    let led = tokio::task::spawn_blocking(move || node.lead_holding(true));
    assert_eq!(led.await.unwrap().unwrap(), Some(held));
}

/// The vector of a document of the lost primary, whose call began with `row`, does not join
/// the copy.
async fn is_told_to_send_the_document(primary: &Shard, copy: &mut Shard, row: u64) {
    let late = vector(row).beside(primary.waiting.get(&row).cloned());
    let late = copy.client.add_vectors(tokio_stream::iter([late])).await;
    let refused = late.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition, "{refused}");
    let says = "Its document may be lost, so send that again first";
    assert!(refused.message().contains(says), "{refused}");
}

/// Also when the node has stopped and started in between, and a client that comes late
/// with a vector hears that its document is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_takes_over_drops_the_documents_that_came_without_their_vectors() {
    for restarts in [false, true] {
        let (primary, mut copy) = cut_off(&format!("takes-over-{restarts}")).await;
        if restarts {
            copy.reopen().await;
        }
        takes_over(&copy, (1, 4, 0)).await;
        assert_eq!(whole_rows(&copy).await, (4, 1, 3));
        is_told_to_send_the_document(&primary, &mut copy, 1).await;

        add_row(&mut copy, 1).await;
        assert_eq!(copy.slot_of_vector(1).await, Some(4));
        copy.client.flush(FlushRequest {}).await.unwrap();
        copy.reopen().await;
        assert_eq!(whole_rows(&copy).await, (5, 2, 3));
        assert_eq!(copy.slot_of_vector(1).await, Some(4));
    }
}

/// The drop is in the log of the new primary, so its own copies follow it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_of_the_new_primary_follows_it_past_the_dropped_documents() {
    let (_primary, mut copy) = cut_off("dropped-and-followed").await;
    takes_over(&copy, (1, 4, 0)).await;
    add_row(&mut copy, 5).await;
    let mut next = Shard::start("dropped-and-followed-next").await;
    sync_once(&from_the_start(&copy, &next)).await.unwrap();
    assert_eq!(whole_rows(&next).await, (5, 2, 3));
    assert_eq!(next.slot_of_vector(5).await, Some(4));
}

/// Nobody brings vectors to a shard for text alone. Its documents are whole without them,
/// also when it could take vectors and has sealed the documents, which counts them among
/// its vector slots.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn documents_that_have_no_vectors_on_the_primary_stay() {
    let primary = Shard::without_vectors("text-alone-primary").await;
    let copy = Shard::without_vectors("text-alone-copy").await;
    text_alone_stays(primary, copy, 0).await;
    let primary = Shard::start("sealed-text-primary").await;
    text_alone_stays(primary, Shard::start("sealed-text-copy").await, 3).await;
}

async fn text_alone_stays(mut primary: Shard, mut copy: Shard, sealed_slots: u64) {
    add_documents(&mut primary, 0..3).await;
    primary.client.flush(FlushRequest {}).await.unwrap();
    assert_eq!(health(&primary).await.num_vectors, sealed_slots);
    let cursor = from_the_start(&primary, &copy);
    round_without("/Flush", &cursor, &copy.node).await;
    takes_over(&copy, (0, 3, 0)).await;
    copy.add_document(3, "text of row 3".into()).await;
    let held = health(&copy).await;
    assert_eq!((held.live_docs, held.document_slots), (4, 4));
}

/// A copy from a snapshot, and a shard that is restored from one, taken while the vectors
/// of two documents were still to come. The snapshot has neither of the two, so nothing
/// is dropped, and their client hears the same. A round that is cut off after it leaves
/// what any other does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_from_a_snapshot_has_no_document_that_waited_for_its_vector() {
    for follows in [false, true] {
        let name = format!("snapshot-and-waiting-{follows}");
        let mut primary = Shard::start(&format!("{name}-primary")).await;
        add_row(&mut primary, 0).await;
        primary.client.flush(FlushRequest {}).await.unwrap();
        add_documents(&mut primary, 1..3).await;
        let (repository, exported) = primary.export("repository").await;
        assert_eq!((exported.document_rows, exported.unsealed_rows), (1, 2));
        let mut copy = Shard::without_vectors(&format!("{name}-copy")).await;
        let request = InstallSnapshotFromRequest {
            source: Some(Source::Directory(repository.display().to_string())),
            ..Default::default()
        };
        copy.client.install_snapshot_from(request).await.unwrap();
        let (mut held, mut dropped) = ((1, 1, 0), 0);
        if follows {
            add_vectors(&mut primary, 1..3).await;
            let cursor = ReplicaCursor {
                wal_generation: exported.wal_generation,
                clock: exported.wal_high_watermark,
                log_id: exported.wal_log_id.clone(),
                ..from_the_start(&primary, &copy)
            };
            cut_off_round(&cursor, &copy.node).await;
            (held, dropped) = ((1, 3, 0), 2);
        }
        takes_over(&copy, held).await;
        assert_eq!(whole_rows(&copy).await, (1 + dropped, 1, dropped));
        is_told_to_send_the_document(&primary, &mut copy, 1).await;
        for row in 1..3 {
            add_row(&mut copy, row).await;
        }
        assert_eq!(whole_rows(&copy).await, (3 + dropped, 3, dropped));
    }
}

/// A shard that led before keeps what waits: the client can still be there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_document_that_waits_on_the_primary_itself_stays() {
    let mut primary = Shard::start("waits-on-the-primary").await;
    add_row(&mut primary, 0).await;
    primary.add_document(1, "text of row 1".into()).await;
    primary.reopen().await;
    primary.node.rows_restored().await.unwrap();
    assert!(primary.node.lead_holding(false).unwrap().is_some());
    primary.add_vector(1).await;
    assert_eq!(whole_rows(&primary).await, (2, 2, 0));
}
