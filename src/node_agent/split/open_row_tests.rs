//! The fence of a split, met by a client that sends a row's document and
//! its vector in two calls, and by one that deletes.

use super::*;
use crate::compaction::segment_staging_hook::{install_at, Point};
use crate::compaction::{CommitFault, FAIL_COMMIT};
use crate::harness::StatesHealth;
use crate::pb::{
    CommitReplacementsRequest, CompactShardRequest, DeleteDocumentsRequest, Replacement,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;

pub(super) type Client = NodeServiceClient<Channel>;

pub(super) fn key_of(row: u64) -> Vec<u8> {
    format!("{row} of the cases").into_bytes()
}

pub(super) fn document(row: u64) -> AddDocumentsRequest {
    AddDocumentsRequest {
        text: format!("document {row}"),
        analysis: Some(body_spec()),
        ..Default::default()
    }
}

pub(super) fn vector(row: u64) -> AddVectorsRequest {
    AddVectorsRequest::vectors_only(
        unit_vectors(1, DIM, row),
        DIM as u32,
        crate::harness::TEST_MODEL,
    )
}

pub(super) async fn add_document(client: &mut Client, row: u64) -> Result<(), tonic::Status> {
    let document = AddDocumentsRequest {
        open_from: client.health_now().await.waits_for_vector,
        ..document(row)
    };
    let request = keyed(vec![document], &[key_of(row)]);
    client.add_documents(request).await.map(|_| ())
}

pub(super) async fn add_vector(client: &mut Client, row: u64) -> Result<(), tonic::Status> {
    let request = keyed(vec![vector(row)], &[key_of(row)]);
    let request = crate::harness::beside(client, request).await;
    client.add_vectors(request).await.map(|_| ())
}

pub(super) async fn delete_a_row(client: &mut Client) -> Result<(), tonic::Status> {
    let delete = DeleteDocumentsRequest {
        doc_ids: vec![0],
        ..Default::default()
    };
    client.delete_documents(delete).await.map(|_| ())
}

pub(super) async fn replace_a_row(client: &mut Client) -> Result<(), tonic::Status> {
    let replace = CommitReplacementsRequest {
        replacements: vec![Replacement {
            old_doc_id: 1,
            new_doc_id: 2,
        }],
        ..Default::default()
    };
    client.commit_replacements(replace).await.map(|_| ())
}

/// Delete a row, and replace another one.
pub(super) async fn delete_both_ways(mut client: Client) -> [Result<(), tonic::Status>; 2] {
    [
        delete_a_row(&mut client).await,
        replace_a_row(&mut client).await,
    ]
}

/// The split with its children built and tailed, and a client of its source.
pub(super) async fn tailed<'a>(
    agent: &NodeAgent,
    planned: &'a (PlacementAction, ClusterPlan),
) -> (Split<'a>, Client) {
    tick(agent).await.unwrap();
    let split = opened(agent, planned).await.unwrap();
    let client = NodeServiceClient::connect(split.source.addr.clone()).await;
    (split, client.unwrap())
}

/// The fence stays on, and the children have every row of the source.
pub(super) async fn assert_drains(agent: &NodeAgent, split: &mut Split<'_>, rows: u64) {
    let source = agent.fence_and_drain(split).await.unwrap();
    assert!(split.source.node.ingest_fence().is_some() && split.state.fenced);
    assert_eq!((source.num_vectors, source.document_slots), (rows, rows));
    let live = split.state.live.as_ref().unwrap().children.iter();
    let in_children: u64 = live
        .map(|child| child.base_vectors + child.applied_vectors)
        .sum();
    assert_eq!(in_children, rows);
}

fn assert_open(refused: &str, split: &Split<'_>) {
    assert!(refused.contains("has no vector yet"), "{refused}");
    let fence = split.source.node.ingest_fence();
    assert_eq!((fence, split.state.fenced), (None, false));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_with_an_open_row_is_not_fenced() {
    let dir = directory("open-row");
    let agent = agent_over(&dir, source(&dir).await);
    let planned = planned("a", 1);
    let (mut split, mut client) = tailed(&agent, &planned).await;
    add_document(&mut client, ROWS).await.unwrap();
    let refused = agent.fence_and_drain(&mut split).await.unwrap_err();
    assert_open(&refused, &split);
    // Only the fence of the split itself comes off.
    let node = split.source.node.clone();
    node.fence_ingest("a publication failed".to_string());
    agent.fence_and_drain(&mut split).await.unwrap_err();
    assert_eq!(node.ingest_fence().as_deref(), Some("a publication failed"));
    node.lift_ingest_fence("a publication failed");
    add_vector(&mut client, ROWS).await.unwrap();
    assert_drains(&agent, &mut split, ROWS + 1).await;
    let refused = add_vector(&mut client, ROWS + 1).await.unwrap_err();
    assert!(refused.message().contains("fenced"), "{refused}");
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A client that is gone can't hold the source up for good: deleting its document ends
/// the waiting, and the source goes on. The split can't, as after any delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deleting_an_open_row_ends_the_waiting_of_a_split() {
    let dir = directory("open-row-deleted");
    let agent = agent_over(&dir, source(&dir).await);
    let planned = planned("a", 1);
    let (mut split, mut client) = tailed(&agent, &planned).await;
    add_document(&mut client, ROWS).await.unwrap();
    let refused = agent.fence_and_drain(&mut split).await.unwrap_err();
    assert_open(&refused, &split);
    let flushed = client.flush(FlushRequest {}).await.unwrap_err();
    assert_eq!(flushed.code(), tonic::Code::FailedPrecondition, "{flushed}");
    let delete = DeleteDocumentsRequest {
        doc_ids: vec![ROWS],
        ..Default::default()
    };
    client.delete_documents(delete).await.unwrap();
    let refused = agent.fence_and_drain(&mut split).await.unwrap_err();
    assert!(refused.contains("were deleted"), "{refused}");
    add_document(&mut client, ROWS + 1).await.unwrap();
    add_vector(&mut client, ROWS + 1).await.unwrap();
    let health = node_health(&split.source.addr, Default::default());
    let health = health.await.unwrap();
    assert_eq!((health.live_docs, health.deleted_docs), (ROWS + 1, 1));
    assert_eq!(health.num_vectors, ROWS + 2);
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A flush would seal a document without its vector, and the shard would take
/// no vector any more. The message names what is missing and asks for nothing
/// else.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_names_what_the_open_row_waits_for() {
    let dir = directory("open-row-words");
    let agent = agent_over(&dir, source(&dir).await);
    let planned = planned("a", 1);
    let (mut split, mut client) = tailed(&agent, &planned).await;
    add_document(&mut client, ROWS).await.unwrap();
    // The tail before the fence meets it first, and an operator reads that.
    let behind = agent.tail_children(&mut split).await.unwrap_err();
    assert!(behind.contains("still 1 clocks behind"), "{behind}");
    assert!(behind.contains("has no vector yet"), "{behind}");
    let no_vector = agent.fence_and_drain(&mut split).await.unwrap_err();
    for row in [ROWS, ROWS + 1] {
        add_vector(&mut client, row).await.unwrap();
    }
    let no_document = agent.fence_and_drain(&mut split).await.unwrap_err();
    for (refused, waits) in [
        (
            no_vector,
            format!("a document of the source \"s0\" has no vector yet (row {ROWS})"),
        ),
        (
            no_document,
            format!(
                "a vector of the source \"s0\" has no document yet (row {})",
                ROWS + 1
            ),
        ),
    ] {
        assert!(refused.contains(&waits), "{refused}");
        assert!(!refused.contains("Flush"), "{refused}");
    }
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A stream that is open when the fence goes up still ends. Its document
/// lands while the split drains the source: before the flush of the drain
/// seals the whole row ahead of it, or after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fence_that_cuts_a_row_in_two_is_taken_off() {
    for (name, point) in [
        ("cut-before", Point::FlushSynced),
        ("cut-after", Point::FlushSealed),
    ] {
        let dir = directory(name);
        let agent = agent_over(&dir, source(&dir).await);
        let planned = planned("a", 1);
        let (mut split, mut client) = tailed(&agent, &planned).await;
        add_document(&mut client, ROWS).await.unwrap();
        add_vector(&mut client, ROWS).await.unwrap();
        let stream = OpenStream::to(&split, ROWS + 1).await;
        let runtime = tokio::runtime::Handle::current();
        install_at(point, dir.join("source"), move |node| {
            assert!(node.ingest_fence().is_some(), "the split drains");
            runtime.block_on(stream.send())
        });
        let refused = agent.fence_and_drain(&mut split).await.unwrap_err();
        assert_open(&refused, &split);
        add_vector(&mut client, ROWS + 1).await.unwrap();
        assert_drains(&agent, &mut split, ROWS + 2).await;
        agent.stop();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// A stream to the source that is open and has not sent its document yet.
pub(super) struct OpenStream {
    row: u64,
    documents: tokio::sync::mpsc::Sender<AddDocumentsRequest>,
    call: tokio::task::JoinHandle<Result<(), String>>,
}

impl OpenStream {
    pub(super) async fn to(split: &Split<'_>, row: u64) -> Self {
        let (documents, stream) = tokio::sync::mpsc::channel(1);
        let mut request = Request::new(ReceiverStream::new(stream));
        let keys = encode_stable_keys(&[key_of(row)]).unwrap();
        let keys = MetadataValue::from_bytes(&keys);
        request
            .metadata_mut()
            .insert_bin(STABLE_KEYS_METADATA, keys);
        let client = NodeServiceClient::connect(split.source.addr.clone()).await;
        let mut client = client.unwrap();
        let call = tokio::spawn(async move {
            let added = client.add_documents(request).await;
            added.map(|_| ()).map_err(|status| status.to_string())
        });
        while !node_health(&split.source.addr, Default::default())
            .await
            .unwrap()
            .ingest_active
        {
            tokio::task::yield_now().await;
        }
        Self {
            row,
            documents,
            call,
        }
    }

    pub(super) async fn send(self) -> Result<(), String> {
        self.documents.send(document(self.row)).await.unwrap();
        drop(self.documents);
        self.call.await.unwrap()
    }
}

/// What such a stream still sends after the drain would be in the retired
/// source alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_waits_for_a_stream_that_is_older_than_its_fence() {
    let dir = directory("open-stream");
    let agent = agent_over(&dir, source(&dir).await);
    let planned = planned("a", 1);
    let (mut split, mut client) = tailed(&agent, &planned).await;
    let stream = OpenStream::to(&split, ROWS).await;
    let refused = agent.fence_and_drain(&mut split).await.unwrap_err();
    assert!(refused.contains("is still open"), "{refused}");
    assert!(split.source.node.ingest_fence().is_some() && split.state.fenced);
    stream.send().await.unwrap();
    let refused = agent.fence_and_drain(&mut split).await.unwrap_err();
    assert_open(&refused, &split);
    add_vector(&mut client, ROWS).await.unwrap();
    assert_drains(&agent, &mut split, ROWS + 1).await;
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The tail takes no delete, and nothing brings one to the children after the
/// drain, where the row would still be live.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fenced_source_takes_no_delete() {
    let dir = directory("late-delete");
    let agent = agent_over(&dir, source(&dir).await);
    let planned = planned("a", 1);
    let (mut split, mut client) = tailed(&agent, &planned).await;
    // The drain flushes only when there is something to read.
    add_document(&mut client, ROWS).await.unwrap();
    add_vector(&mut client, ROWS).await.unwrap();
    let (tell, during) = std::sync::mpsc::channel();
    let runtime = tokio::runtime::Handle::current();
    let deleting = client.clone();
    install_at(Point::FlushSynced, dir.join("source"), move |_| {
        let answers = runtime.block_on(delete_both_ways(deleting));
        tell.send(answers).map_err(|error| error.to_string())
    });
    assert_drains(&agent, &mut split, ROWS + 1).await;
    let after = delete_both_ways(client).await;
    for answer in during.recv().unwrap().into_iter().chain(after) {
        let refused = answer.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        assert!(refused.message().contains("is splitting into"), "{refused}");
    }
    let health = node_health(&split.source.addr, Default::default())
        .await
        .unwrap();
    assert_eq!(health.deleted_docs, 0);
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The split cannot go on after such a delete, and the source stays the one
/// that takes the writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_with_a_deleted_row_is_not_fenced() {
    let dir = directory("early-delete");
    let agent = agent_over(&dir, source(&dir).await);
    let planned = planned("a", 1);
    let (mut split, mut client) = tailed(&agent, &planned).await;
    for answer in delete_both_ways(client.clone()).await {
        answer.unwrap();
    }
    let refused = agent.fence_and_drain(&mut split).await.unwrap_err();
    assert!(refused.contains("were deleted"), "{refused}");
    let fence = split.source.node.ingest_fence();
    assert_eq!((fence, split.state.fenced), (None, false));
    add_document(&mut client, ROWS).await.unwrap();
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Leave a compaction of `node` with its last step undone.
async fn compact_halfway(node: &NodeServiceImpl) {
    let node = node.clone();
    let compacting = tokio::task::spawn_blocking(move || {
        FAIL_COMMIT.with(|fail| fail.set(Some(CommitFault::Removal)));
        let failed = node.compact_shard(&CompactShardRequest::default());
        assert_eq!(FAIL_COMMIT.with(std::cell::Cell::take), None);
        failed.unwrap_err();
    });
    compacting.await.unwrap();
}

/// The split finishes the compaction, or it would follow a log that the next start of
/// its source removes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_finishes_a_compaction_before_it_reads_the_log() {
    let dir = directory("halfway-compaction");
    let source = source(&dir).await;
    let node = source.node.clone();
    let agent = agent_over(&dir, source);
    compact_halfway(&node).await;
    let planned = planned("a", 1);
    let mut split = opened(&agent, &planned).await.unwrap();
    agent.build_split_children(&mut split).await.unwrap();
    assert!(crate::node::read_shard(&node.state)
        .pending_compaction
        .is_none());
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A newer generation than the live one is on disk, as a compaction that failed
/// can leave: a copy of the log with a delete the live log does not have. The
/// split reads the generation the settle step named, so its children have every
/// row, not the copy's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_reads_the_generation_the_settle_step_names() {
    let dir = directory("newer-generation-on-disk");
    let source = source(&dir).await;
    let node = source.node.clone();
    let agent = agent_over(&dir, source);
    let live = crate::node::read_shard(&node.state)
        .wal
        .as_ref()
        .unwrap()
        .dir()
        .to_path_buf();
    let name = live.file_name().unwrap().to_str().unwrap();
    let number: u64 = name.strip_prefix("gen-").unwrap().parse().unwrap();
    let newer = live.with_file_name(format!("gen-{:06}", number + 1));
    std::fs::create_dir_all(&newer).unwrap();
    for entry in std::fs::read_dir(&live).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), newer.join(entry.file_name())).unwrap();
    }
    let manifest = crate::wal::read_manifest(&newer).unwrap();
    let mut copy = crate::wal::WalWriter::resume(&newer, manifest).unwrap();
    let delete = crate::pb::wal::LoggedDeleteDocument { doc_id: 0 };
    copy.append(crate::pb::wal::wal_record::Op::DeleteDocument(delete))
        .unwrap();
    copy.flush().unwrap();
    drop(copy);
    let planned = planned("a", 1);
    let mut split = opened(&agent, &planned).await.unwrap();
    agent.build_split_children(&mut split).await.unwrap();
    let live = split.state.live.as_ref().unwrap();
    assert_eq!(live.source_wal_generation, number);
    agent.tail_children(&mut split).await.unwrap();
    assert_drains(&agent, &mut split, ROWS).await;
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A client that has sent a document and not its vector yet can still send the vector
/// after a split has finished a compaction of the shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_that_finishes_a_compaction_leaves_an_open_row_open() {
    let dir = directory("open-row-compacted");
    let source = source(&dir).await;
    let (node, addr) = (source.node.clone(), source.addr.clone());
    let agent = agent_over(&dir, source);
    compact_halfway(&node).await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    add_document(&mut client, ROWS).await.unwrap();
    let waits = tick(&agent).await;
    add_vector(&mut client, ROWS).await.unwrap();
    let waits = waits.unwrap_err();
    assert!(waits.contains("has no vector yet"), "{waits}");
    let planned = planned("a", 1);
    let mut split = opened(&agent, &planned).await.unwrap();
    agent.tail_children(&mut split).await.unwrap();
    assert_drains(&agent, &mut split, ROWS + 1).await;
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}
