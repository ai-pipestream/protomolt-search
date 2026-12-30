//! What a reader of the log gets while others write.

use super::*;
use crate::pb::node_service_server::NodeService;
use crate::pb::wal::{wal_record::Op, WalRecord};
use crate::pb::{ReadWalRequest, ReadWalResponse};

pub(super) fn append_row(node: &NodeServiceImpl, text: String, vector: Option<Vec<f32>>) {
    let analysis = Some(body_spec());
    let analyzed = crate::analyzer::analyze_document_native(&text, analysis.as_ref()).unwrap();
    let row = crate::node::MaterializedDocument {
        doc: AddDocumentsRequest {
            text,
            analysis,
            ..Default::default()
        },
        analyzed,
        vector,
        stable_routing_key: None,
    };
    let mut guard = write_shard(&node.state);
    node.apply_document_locked(&mut guard, row, &mut 0, &mut 0)
        .unwrap();
}

fn delete(node: &NodeServiceImpl, row: u64) {
    let mut guard = write_shard(&node.state);
    node.delete_documents_locked(&mut guard, &[row], None)
        .unwrap();
}

pub(super) fn end_of_log(node: &NodeServiceImpl) -> u64 {
    let guard = read_shard(&node.state);
    guard.wal.as_ref().unwrap().high_watermark()
}

/// The identity of the node's live log.
fn log_of(node: &NodeServiceImpl) -> String {
    let guard = read_shard(&node.state);
    guard
        .wal
        .as_ref()
        .expect("a WAL shard")
        .log_id()
        .to_string()
}

fn flush_log(node: &NodeServiceImpl) {
    let mut guard = write_shard(&node.state);
    guard.wal.as_mut().unwrap().flush().unwrap();
}

/// What a reader of the log gets after `after_clock`: the texts of the
/// documents, and the frame that describes the shard at their end.
async fn read_log(node: &NodeServiceImpl, after_clock: u64) -> (Vec<String>, ReadWalResponse) {
    let request = Request::new(ReadWalRequest {
        generation: 0,
        after_clock,
        log_id: log_of(node),
    });
    let mut feed = node.read_wal(request).await.unwrap().into_inner();
    let mut texts = Vec::new();
    loop {
        let frame = tokio_stream::StreamExt::next(&mut feed)
            .await
            .expect("the feed ends with its last frame")
            .unwrap();
        if frame.completed {
            return (texts, frame);
        }
        let record: WalRecord = prost::Message::decode(frame.record.as_slice()).unwrap();
        if let Some(Op::AddDocuments(add)) = record.op {
            texts.extend(add.documents.into_iter().map(|document| document.text));
        }
    }
}

/// Vectors, document slots, live rows and deleted rows of the prefix.
fn counts(end: &ReadWalResponse) -> [u64; 4] {
    [
        end.num_vectors,
        end.document_slots,
        end.live_docs,
        end.deleted_docs,
    ]
}

/// Another client writes between the flush of the reader and its read. The
/// document is larger than the write buffer of the log, so it is in the file
/// before anything syncs or seals it, and a crash of the shard cuts it off.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_of_the_log_gets_no_row_that_a_crash_takes_back() {
    let fixture = Fixture::new();
    append_row(&fixture.node, "first".into(), Some(fixture.vector.clone()));
    let index_path = fixture.config.index_path.clone().unwrap();
    let vector = fixture.vector.clone();
    segment_staging_hook::install_at(Point::FlushSealed, index_path, move |node| {
        append_row(node, "lost ".repeat(4096), Some(vector));
        delete(node, 0);
        Ok(())
    });
    let (read, end) = read_log(&fixture.node, 0).await;
    assert_eq!((read, counts(&end)), (vec!["first".into()], [1, 1, 1, 0]));

    let vector = fixture.vector.clone();
    let config = fixture.config.clone();
    flush_log(&fixture.node);
    let directory = fixture.crash();
    let node = NodeServiceImpl::open(config, None).unwrap();
    append_row(&node, "second".into(), Some(vector));
    let (read, end) = read_log(&node, end.high_watermark).await;
    assert_eq!((read, counts(&end)), (vec!["second".into()], [2, 2, 2, 0]));
    drop(node);
    std::fs::remove_dir_all(&directory).unwrap();
}

/// A copy can hold rows that its shard has not sealed yet, when an earlier
/// version of the shard handed them out. Going on from there would skip the
/// rows that take their clocks after a crash.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_ahead_of_the_last_seal_has_to_come_back() {
    let fixture = Fixture::new();
    append_row(&fixture.node, "first".into(), Some(fixture.vector.clone()));
    let first = end_of_log(&fixture.node);
    let index_path = fixture.config.index_path.clone().unwrap();
    let vector = fixture.vector.clone();
    segment_staging_hook::install_at(Point::FlushSealed, index_path, move |node| {
        for text in ["second", "third", "fourth"] {
            append_row(node, text.into(), Some(vector.clone()));
        }
        Ok(())
    });
    // The marker of the flush, and "second".
    let after_clock = first + 2;
    let request = ReadWalRequest {
        generation: 0,
        after_clock,
        log_id: log_of(&fixture.node),
    };
    let refused = fixture.node.read_wal(Request::new(request)).await;
    let refused = refused.map(|_| ()).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(refused.message().contains("retry once"), "{refused}");
    let (read, _) = read_log(&fixture.node, after_clock).await;
    assert_eq!(read, ["third", "fourth"]);
}

/// What a call to `ReadWal` with `request`, meant for `shard`, is refused for.
async fn refusal(
    node: &NodeServiceImpl,
    shard: &crate::pb::ShardIdentity,
    request: ReadWalRequest,
) -> Option<tonic::Status> {
    let call = crate::shard_name::meant_for(shard, request);
    node.read_wal(call).await.err()
}

/// The log check and the shard check of a reader stand apart: each refuses a
/// reader that only the other one would let through.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_is_refused_for_another_log_and_for_another_shard() {
    let fixture = Fixture::new();
    append_row(&fixture.node, "first".into(), Some(fixture.vector.clone()));
    let own = fixture.node.shard_identity();
    let other = crate::pb::ShardIdentity {
        slot_offset: own.slot_offset + 1,
        ..own.clone()
    };
    let at = |log_id: String| ReadWalRequest {
        generation: 0,
        after_clock: 0,
        log_id,
    };

    let another_log = refusal(&fixture.node, &own, at("another log".into())).await;
    let another_log = another_log.expect("a reader of another log is refused");
    assert_eq!(another_log.code(), tonic::Code::FailedPrecondition);
    assert!(
        another_log.message().contains("WAL log mismatch"),
        "{another_log:?}"
    );

    let another_shard = refusal(&fixture.node, &other, at(log_of(&fixture.node))).await;
    let another_shard = another_shard.expect("a reader meant for another shard is refused");
    assert_eq!(another_shard.code(), tonic::Code::Unavailable);
    assert!(
        another_shard.message().contains("the call is meant for"),
        "{another_shard:?}"
    );

    let own_log = refusal(&fixture.node, &own, at(log_of(&fixture.node))).await;
    assert!(own_log.is_none(), "{own_log:?}");
}
