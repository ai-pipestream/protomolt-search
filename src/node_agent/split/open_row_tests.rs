//! The fence of a split, met by a client that sends a row's document and
//! its vector in two calls.

use super::*;
use crate::compaction::segment_staging_hook::{install_at, Point};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;

type Client = NodeServiceClient<Channel>;

fn key_of(row: u64) -> Vec<u8> {
    format!("{row} of the cases").into_bytes()
}

fn document(row: u64) -> AddDocumentsRequest {
    AddDocumentsRequest {
        text: format!("document {row}"),
        analysis: Some(body_spec()),
        ..Default::default()
    }
}

async fn add_document(client: &mut Client, row: u64) {
    let request = keyed(vec![document(row)], &[key_of(row)]);
    client.add_documents(request).await.unwrap();
}

async fn add_vector(client: &mut Client, row: u64) -> Result<(), tonic::Status> {
    let vector = AddVectorsRequest::vectors_only(unit_vectors(1, DIM, row), DIM as u32);
    let request = keyed(vec![vector], &[key_of(row)]);
    client.add_vectors(request).await.map(|_| ())
}

/// The split with its children built and tailed, and a client of its source.
async fn tailed<'a>(
    agent: &NodeAgent,
    planned: &'a (PlacementAction, ClusterPlan),
) -> (Split<'a>, Client) {
    tick(agent).await.unwrap();
    let split = opened(agent, planned).await.unwrap();
    let client = NodeServiceClient::connect(split.source.addr.clone()).await;
    (split, client.unwrap())
}

/// The fence stays on, and the children have every row of the source.
async fn assert_drains(agent: &NodeAgent, split: &mut Split<'_>, rows: u64) {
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
    add_document(&mut client, ROWS).await;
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

/// A stream that is open when the fence goes up still ends. Its document
/// lands while the split drains the source.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fence_that_cuts_a_row_in_two_is_taken_off() {
    let dir = directory("cut-row");
    let agent = agent_over(&dir, source(&dir).await);
    let planned = planned("a", 1);
    let (mut split, mut client) = tailed(&agent, &planned).await;
    add_document(&mut client, ROWS).await;
    add_vector(&mut client, ROWS).await.unwrap();

    let (documents, stream) = tokio::sync::mpsc::channel(1);
    let mut request = Request::new(ReceiverStream::new(stream));
    let keys = encode_stable_keys(&[key_of(ROWS + 1)]).unwrap();
    let keys = MetadataValue::from_bytes(&keys);
    request
        .metadata_mut()
        .insert_bin(STABLE_KEYS_METADATA, keys);
    let mut writer = client.clone();
    let call = tokio::spawn(async move { writer.add_documents(request).await });
    while !node_health(&split.source.addr).await.unwrap().ingest_active {
        tokio::task::yield_now().await;
    }
    let runtime = tokio::runtime::Handle::current();
    install_at(Point::FlushSealed, dir.join("source"), move |node| {
        assert!(node.ingest_fence().is_some(), "the split drains");
        let added = runtime.block_on(async {
            documents.send(document(ROWS + 1)).await.unwrap();
            drop(documents);
            call.await.unwrap()
        });
        added.map(|_| ()).map_err(|status| status.to_string())
    });
    let refused = agent.fence_and_drain(&mut split).await.unwrap_err();
    assert_open(&refused, &split);
    add_vector(&mut client, ROWS + 1).await.unwrap();
    assert_drains(&agent, &mut split, ROWS + 2).await;
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}
