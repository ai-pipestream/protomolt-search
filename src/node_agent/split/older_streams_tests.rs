//! Streams that were open before their shard became a copy: a client's ends
//! with a refusal, and one of the catch-up goes on.

use tokio::sync::mpsc::{channel, Sender};
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::StreamExt;

use super::open_row::{document, vector, Client};
use super::*;
use crate::compaction::segment_staging_hook::{install_at, Point};
use crate::pb::{HealthRequest, HealthResponse, IngestMappedRequest};
use crate::replication::REPLICA_WRITE_METADATA;

/// Why the split has closed the shard.
pub(super) const REASON: &str = "it moves";

async fn health(client: &Client) -> HealthResponse {
    let health = client.clone().health(HealthRequest {}).await;
    health.unwrap().into_inner()
}

/// The rows that `call` has brought to the shard.
async fn rows_by(client: &Client, call: &str) -> u64 {
    let health = health(client).await;
    match call {
        "AddVectors" => health.num_vectors,
        _ => health.document_slots,
    }
}

/// `messages` as a client sends them, or as a catch-up that `replays` the log
/// of the primary does.
fn marked<T>(messages: T, replays: bool) -> Request<T> {
    let mut request = Request::new(messages);
    if replays {
        let mark = MetadataValue::from_static("1");
        request.metadata_mut().insert(REPLICA_WRITE_METADATA, mark);
    }
    request
}

/// An open stream, which sends a row for each number.
struct Writer {
    rows: Sender<u64>,
    call: JoinHandle<Result<(), tonic::Status>>,
}

impl Writer {
    /// A stream of `call` that the shard has let in.
    async fn open(client: &Client, call: &'static str, replays: bool) -> Self {
        let (rows, numbers) = channel(1);
        let numbers = ReceiverStream::new(numbers);
        let mut to = client.clone();
        let call = tokio::spawn(async move {
            match call {
                "AddDocuments" => {
                    let documents = marked(numbers.map(document), replays);
                    to.add_documents(documents).await.map(|_| ())
                }
                "AddVectors" => {
                    let vectors = marked(numbers.map(vector), replays);
                    to.add_vectors(vectors).await.map(|_| ())
                }
                _ => {
                    let messages = numbers.map(|_| IngestMappedRequest::default());
                    to.ingest_mapped(messages).await.map(|_| ())
                }
            }
        });
        while !health(client).await.ingest_active && !call.is_finished() {
            tokio::task::yield_now().await;
        }
        Self { rows, call }
    }

    /// Send the last rows and end the stream.
    async fn end(self, last: &[u64]) -> Result<(), tonic::Status> {
        for row in last {
            // The shard can have ended the stream, and then nobody listens.
            if self.rows.send(*row).await.is_err() {
                break;
            }
        }
        drop(self.rows);
        self.call.await.unwrap()
    }
}

pub(super) fn assert_refused_by_a_copy(answer: Result<(), tonic::Status>, call: &str) {
    let refused = answer.err().unwrap_or_else(|| panic!("{call} got a yes"));
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{call}");
    assert!(
        refused.message().contains("holds a copy"),
        "{call}: {refused}"
    );
}

/// The split waits for a stream that it found open. Once another node is the
/// primary nobody does, and the primary never gets what the stream brings.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_goes_on_in_an_older_stream_gets_no_yes_from_a_copy() {
    for call in ["AddDocuments", "AddVectors"] {
        let dir = directory(&format!("older-{call}"));
        let served = source(&dir).await;
        let client = NodeServiceClient::connect(served.addr).await.unwrap();
        let writer = Writer::open(&client, call, false).await;
        served.node.fence_new_rows(REASON.to_string());
        writer.rows.send(ROWS).await.unwrap();
        while rows_by(&client, call).await == ROWS {
            tokio::task::yield_now().await;
        }
        served.node.fence_clients(REASON.to_string());
        assert_refused_by_a_copy(writer.end(&[ROWS + 1]).await, call);
        assert_eq!(rows_by(&client, call).await, ROWS + 1, "{call}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// The row was on its way when the shard became a copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_that_waited_for_the_shard_does_not_get_into_a_copy() {
    for call in ["AddDocuments", "AddVectors"] {
        let dir = directory(&format!("late-{call}"));
        let served = source(&dir).await;
        let client = NodeServiceClient::connect(served.addr).await.unwrap();
        let writer = Writer::open(&client, call, false).await;
        install_at(Point::ShardAwaited, dir.join("source"), |node| {
            node.fence_clients(REASON.to_string());
            Ok(())
        });
        assert_refused_by_a_copy(writer.end(&[ROWS]).await, call);
        assert_eq!(rows_by(&client, call).await, ROWS, "{call}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// A shard takes one stream at a time, so one that sends nothing would keep
/// the catch-up out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_stream_of_a_client_leaves_its_place_in_a_copy() {
    for call in ["AddDocuments", "AddVectors", "IngestMapped"] {
        let dir = directory(&format!("idle-{call}"));
        let served = source(&dir).await;
        let client = NodeServiceClient::connect(served.addr).await.unwrap();
        let writer = Writer::open(&client, call, false).await;
        served.node.fence_clients(REASON.to_string());
        let ended = tokio::time::timeout(HANG, writer.call).await;
        let ended = ended.unwrap_or_else(|_| panic!("{call} is still open"));
        assert_refused_by_a_copy(ended.unwrap(), call);
        assert!(!health(&client).await.ingest_active, "{call}");
        let next = Writer::open(&client, "AddVectors", true).await;
        next.end(&[ROWS]).await.unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// A failed publication closes a shard for new streams alone, and one that was
/// open goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_of_a_client_ends_in_a_copy_that_another_fence_had_closed() {
    for call in ["AddDocuments", "AddVectors", "IngestMapped"] {
        let dir = directory(&format!("closed-before-{call}"));
        let served = source(&dir).await;
        let client = NodeServiceClient::connect(served.addr).await.unwrap();
        let writer = Writer::open(&client, call, false).await;
        served.node.fence_ingest("a publication failed".to_string());
        served.node.fence_clients(REASON.to_string());
        let ended = tokio::time::timeout(HANG, writer.call).await;
        let ended = ended.unwrap_or_else(|_| panic!("{call} is still open"));
        assert_refused_by_a_copy(ended.unwrap(), call);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// The agent closes the copy again on every tick.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_of_the_catch_up_goes_on_in_a_copy() {
    for call in ["AddDocuments", "AddVectors"] {
        let dir = directory(&format!("replayed-{call}"));
        let served = source(&dir).await;
        let client = NodeServiceClient::connect(served.addr).await.unwrap();
        served.node.fence_new_rows(REASON.to_string());
        served.node.fence_clients(REASON.to_string());
        let writer = Writer::open(&client, call, true).await;
        served.node.fence_clients(REASON.to_string());
        writer.end(&[ROWS, ROWS + 1]).await.unwrap();
        assert_eq!(rows_by(&client, call).await, ROWS + 2, "{call}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
