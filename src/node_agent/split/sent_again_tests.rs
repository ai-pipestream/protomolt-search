//! A write stream that its writer sends again, because it lost the answer to the first try.

use prost::Message as _;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, IntoStreamingRequest, Response};

use super::mapped_stream::mapped_row;
use super::*;
use crate::pb::ingest_mapped_request::Payload;
use crate::pb::wal::wal_record;
use crate::pb::{CompactShardRequest, IngestMappedRequest, WriteCall};

#[path = "sent_again_tests/failing_log.rs"]
mod failing_log;
/// The two calls of a client that brings documents and vectors by themselves.
#[path = "sent_again_tests/in_two_calls.rs"]
mod in_two_calls;
#[path = "sent_again_tests/other_ways.rs"]
mod other_ways;

/// How many rows the stream has, and how many of them have come when it breaks.
const ALL: u64 = 5;
const BEFORE: u64 = 3;

/// What happens to the node before the stream comes again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Between {
    Nothing,
    /// It stops in good order and starts again.
    Restart,
    /// It loses all that it has not synced, so no row of the first try is left.
    Crash,
    /// It writes its log and its files anew, without a row deleted meanwhile.
    Compaction,
    /// The same while it still has the first try.
    CompactionBeside,
}

fn document(number: u64) -> AddDocumentsRequest {
    AddDocumentsRequest {
        text: format!("{number:04}"),
        analysis: Some(body_spec()),
        ..Default::default()
    }
}

fn vector(number: u64) -> AddVectorsRequest {
    AddVectorsRequest {
        vectors: unit_vectors(1, DIM, number),
        dim: DIM as u32,
        embedding_model: crate::harness::TEST_MODEL.into(),
        ..Default::default()
    }
}

/// The messages of a mapped stream with the rows `numbers`.
fn mapped(numbers: std::ops::Range<u64>) -> Vec<IngestMappedRequest> {
    let [bind, row] = mapped_row();
    let row = |number: u64| {
        let mut row = row.clone();
        let Some(Payload::Document(bytes)) = &mut row.payload else {
            unreachable!("the second one is a row")
        };
        let text = bytes.windows(4).position(|part| part == b"text").unwrap();
        bytes[text..text + 4].copy_from_slice(format!("{number:04}").as_bytes());
        row
    };
    std::iter::once(bind).chain(numbers.map(row)).collect()
}

/// `rows` as call `number` of a writer that waits for no other, which repeats `first_try`.
fn named<T>(
    number: u64,
    first_try: u64,
    rows: Vec<T>,
) -> (mpsc::Sender<T>, Request<ReceiverStream<T>>)
where
    T: Send + 'static,
{
    let (open, sent) = mpsc::channel(rows.len() + 1);
    for row in rows {
        assert!(open.try_send(row).is_ok());
    }
    let name = WriteCall {
        writer: vec![7; 16],
        number,
        first_try,
        ..WriteCall::default()
    };
    let mut request = ReceiverStream::new(sent).into_streaming_request();
    let name = MetadataValue::from_bytes(&name.encode_to_vec());
    let metadata = request.metadata_mut();
    metadata.insert_bin(crate::write_calls::WRITE_CALL_METADATA, name);
    (open, request)
}

async fn health(node: &NodeServiceImpl) -> crate::pb::HealthResponse {
    use crate::pb::node_service_server::NodeService;
    let health = node.health(Request::new(crate::pb::HealthRequest {}));
    health.await.unwrap().into_inner()
}

/// How many rows of any kind the node has.
async fn stored(node: &NodeServiceImpl) -> u64 {
    let health = health(node).await;
    health.num_vectors.max(health.document_slots)
}

async fn is_busy(node: &NodeServiceImpl) -> bool {
    health(node).await.ingest_active
}

/// The rows in the log of the shard: the number of a document, or of a vector.
fn logged(index: &Path) -> Vec<u64> {
    let (_, log) = crate::wal::latest_gen(&crate::wal::wal_dir(index))
        .unwrap()
        .unwrap();
    let number_of = |vectors: &[f32]| {
        let same = |number: &u64| unit_vectors(1, DIM, *number) == vectors;
        (0..100).find(same).unwrap()
    };
    let records = crate::wal::read_clocked_records(&log, 0).unwrap();
    let mut documents = Vec::new();
    let mut vectors = Vec::new();
    for record in records {
        match record.op.unwrap() {
            wal_record::Op::AddDocuments(add) => {
                documents.extend(
                    add.documents
                        .iter()
                        .map(|it| it.text.parse::<u64>().unwrap()),
                );
            }
            wal_record::Op::AddVectors(add) if documents.is_empty() => {
                vectors.push(number_of(&add.batch.unwrap().vectors));
            }
            _ => {}
        }
    }
    if documents.is_empty() {
        vectors
    } else {
        documents
    }
}

async fn open_node(index: &Path) -> (NodeServiceImpl, String, Server) {
    let config = NodeConfig {
        integer_fields: vec!["id".to_string()],
        ..shard_config(Some(index.to_path_buf()))
    };
    let node = NodeServiceImpl::open(config, None).unwrap();
    let (addr, server) = serve_node(node.clone()).await;
    (node, addr, server)
}

/// Let `between` happen to the node, with a row of the first try deleted before a compaction.
async fn pass(
    between: Between,
    index: &Path,
    (node, addr, server): (NodeServiceImpl, String, Server),
) -> (NodeServiceImpl, String, Server) {
    match between {
        Between::Nothing => (node, addr, server),
        Between::Restart | Between::Crash => {
            if between == Between::Restart {
                node.flush_before_exit().await.flushed.unwrap();
            }
            server.abort();
            assert!(server.await.unwrap_err().is_cancelled());
            drop(node);
            open_node(index).await
        }
        Between::Compaction | Between::CompactionBeside => {
            let mut client = client_of(&addr).await.unwrap();
            client.flush(FlushRequest::default()).await.unwrap();
            let doc_ids = vec![2];
            let delete = crate::pb::DeleteDocumentsRequest {
                doc_ids,
                expected_wal_generation: None,
            };
            client.delete_documents(delete).await.unwrap();
            let compacted = client.compact_shard(CompactShardRequest::default()).await;
            assert_eq!(compacted.unwrap().get_ref().tombstones_reclaimed, 1);
            (node, addr, server)
        }
    }
}

macro_rules! sends_again {
    ($call:ident, $rows:expr, $between:expr) => {{
        let label = format!("again-{}-{:?}", stringify!($call), $between);
        let dir = directory(&label);
        let index = dir.join("shard");
        let node = open_node(&index).await;
        configure(&node.1).await.expect(&label);
        let mut client = client_of(&node.1).await.unwrap();
        // One row of another call, which is durable.
        let (open, sent) = named(1, 0, $rows(9..10));
        drop(open);
        client.$call(sent).await.expect(&label);
        client.flush(FlushRequest::default()).await.expect(&label);

        let (open, sent) = named(2, 0, $rows(0..BEFORE));
        let first = tokio::spawn(async move { client.$call(sent).await.map(Response::into_inner) });
        let arrive = async {
            while stored(&node.0).await < 1 + BEFORE {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(HANG, arrive).await.expect(&label);
        if !matches!($between, Between::Nothing | Between::CompactionBeside) {
            // The node ends the stream before it stops or compacts.
            first.abort();
            let is_over = async {
                while is_busy(&node.0).await {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            };
            tokio::time::timeout(HANG, is_over).await.expect(&label);
        }
        let node = pass($between, &index, node).await;

        let mut client = client_of(&node.1).await.unwrap();
        let (rows, sent) = named(3, 2, $rows(0..ALL));
        drop(rows);
        let answer = client.$call(sent).await.expect(&label).into_inner();
        let had = if $between == Between::Crash {
            0
        } else {
            BEFORE
        };
        assert_eq!(
            (answer.already_stored, answer.added),
            (had, ALL - had),
            "{label}"
        );
        // This answer is lost too. Everything is stored.
        let (rows, sent) = named(4, 2, $rows(0..ALL));
        drop(rows);
        let answer = client.$call(sent).await.expect(&label).into_inner();
        assert_eq!((answer.already_stored, answer.added), (ALL, 0), "{label}");
        // The second try, held up on its way.
        let (_rows, sent) = named(3, 2, $rows(0..ALL));
        let late = client.$call(sent).await.unwrap_err();
        assert_eq!(late.code(), Code::Aborted, "{label}: {late}");
        client.flush(FlushRequest::default()).await.expect(&label);
        let mut stored = logged(&index);
        let mut expected = vec![9, 0, 1, 2, 3, 4];
        if matches!($between, Between::Compaction | Between::CompactionBeside) {
            expected.remove(2);
            // It orders the rows anew.
            expected.sort_unstable();
            stored.sort_unstable();
        }
        assert_eq!(stored, expected, "{label}");
        drop(open);
        node.2.abort();
        std::fs::remove_dir_all(&dir).unwrap();
    }};
}

const BETWEEN: [Between; 5] = [
    Between::Nothing,
    Between::Restart,
    Between::Crash,
    Between::Compaction,
    Between::CompactionBeside,
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn documents_that_are_sent_again_are_stored_once() {
    let documents = |rows: std::ops::Range<u64>| rows.map(document).collect::<Vec<_>>();
    for between in BETWEEN {
        sends_again!(add_documents, documents, between);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vectors_that_are_sent_again_are_stored_once() {
    let vectors = |rows: std::ops::Range<u64>| rows.map(vector).collect::<Vec<_>>();
    for between in BETWEEN {
        sends_again!(add_vectors, vectors, between);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mapped_rows_that_are_sent_again_are_stored_once() {
    for between in BETWEEN {
        sends_again!(ingest_mapped, mapped, between);
    }
}

/// The shard has rows that can be those of the first try and does not know. A stream that is
/// not the one of the first try is no other try.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_that_the_shard_cannot_go_on_with_is_refused() {
    let dir = directory("again-refused");
    let index = dir.join("shard");
    let (_node, addr, server) = open_node(&index).await;
    let mut client = client_of(&addr).await.unwrap();
    let documents = |rows: std::ops::Range<u64>| rows.map(document).collect::<Vec<_>>();
    let other = client.clone();
    let send = |number, first_try, rows| {
        let mut client = other.clone();
        async move {
            let (open, sent) = named(number, first_try, rows);
            drop(open);
            client.add_documents(sent).await.map(Response::into_inner)
        }
    };
    let unknown = send(3, 2, documents(0..2)).await.unwrap_err();
    assert_eq!(unknown.code(), Code::FailedPrecondition, "{unknown}");
    assert!(unknown.message().contains("taken nothing"), "{unknown}");
    let first = send(4, 0, documents(0..3)).await.unwrap();
    assert_eq!(first.added, 3);
    let shorter = send(5, 4, documents(0..2)).await.unwrap_err();
    assert_eq!(shorter.code(), Code::InvalidArgument, "{shorter}");
    let batches = |rows: u64| AddVectorsRequest {
        vectors: unit_vectors(rows as usize, DIM, 1),
        first_row: first.first_row.clone(),
        ..vector(0)
    };
    for (number, first_try, rows) in [(6, 0, 2), (7, 6, 1), (8, 6, 3)] {
        let (open, sent) = named(number, first_try, vec![batches(rows)]);
        drop(open);
        let answer = client.add_vectors(sent).await;
        assert_eq!(answer.is_ok(), first_try == 0, "{rows}: {answer:?}");
    }
    let mut third = batches(1);
    third.first_row.as_mut().unwrap().id += 2;
    let (open, sent) = named(9, 0, vec![third]);
    drop(open);
    client.add_vectors(sent).await.unwrap();

    // Nothing of call 10 has come, and the log goes back to before it. That does not hold any
    // more once it has rows from the log of another copy, which can be those of the call.
    let absent = send(11, 10, documents(3..4)).await.unwrap();
    assert_eq!((absent.already_stored, absent.added), (0, 1));
    let mut replayed = tokio_stream::iter(documents(4..5)).into_streaming_request();
    let says_so = MetadataValue::from_static("true");
    let metadata = replayed.metadata_mut();
    metadata.insert(crate::replication::REPLICA_WRITE_METADATA, says_so);
    client.add_documents(replayed).await.unwrap();
    let unknown = send(13, 12, documents(5..6)).await.unwrap_err();
    assert_eq!(unknown.code(), Code::FailedPrecondition, "{unknown}");
    server.abort();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The shard has let the stream in, and writes its log anew before the first row comes: for
/// a compaction, or because it lost the one it had.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_rows_of_a_stream_that_began_before_a_new_log_count_as_its_own() {
    for is_lost in [false, true] {
        first_rows_after_a_new_log(is_lost).await;
    }
}

async fn first_rows_after_a_new_log(is_lost: bool) {
    let dir = directory("again-first-row");
    let index = dir.join("shard");
    let node = open_node(&index).await;
    configure(&node.1).await.unwrap();
    let mut client = client_of(&node.1).await.unwrap();
    let documents = |rows: std::ops::Range<u64>| rows.map(document).collect::<Vec<_>>();
    let (before, sent) = named(1, 0, documents(5..9));
    drop(before);
    client.add_documents(sent).await.unwrap();

    let (rows, sent) = named(2, 0, Vec::new());
    let first = tokio::spawn(async move { client.add_documents(sent).await.map(drop) });
    let wait = std::time::Duration::from_millis(5);
    let begin = async {
        while !is_busy(&node.0).await {
            tokio::time::sleep(wait).await;
        }
    };
    tokio::time::timeout(HANG, begin).await.unwrap();
    let node = if is_lost {
        // Until then the documents can wait for vectors, and no new log can begin.
        let mut client = client_of(&node.1).await.unwrap();
        client.flush(FlushRequest::default()).await.unwrap();
        failing_log::lose_the_log(&dir, &node).await;
        node
    } else {
        pass(Between::CompactionBeside, &index, node).await
    };
    let had = stored(&node.0).await;
    rows.send(document(0)).await.unwrap();
    let arrive = async {
        while stored(&node.0).await == had {
            tokio::time::sleep(wait).await;
        }
    };
    tokio::time::timeout(HANG, arrive).await.unwrap();

    let mut client = client_of(&node.1).await.unwrap();
    let (again, sent) = named(3, 2, documents(0..2));
    drop(again);
    let answer = client.add_documents(sent).await.unwrap().into_inner();
    assert_eq!((answer.already_stored, answer.added), (1, 1));
    assert_eq!(first.await.unwrap().unwrap_err().code(), Code::Aborted);
    node.2.abort();
    std::fs::remove_dir_all(&dir).unwrap();
}
