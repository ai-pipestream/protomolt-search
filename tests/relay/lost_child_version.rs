//! The version of its rows that a relay's stream states.

use super::*;
use pipestream_search::harness::{seeded_index, stated_embedding, TEST_MODEL};
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::StreamSearchSummary;
use tonic::Code;

/// The end of a stream over `relay` that takes an answer without a child.
async fn summary(relay: &str, vector: Vec<f32>) -> StreamSearchSummary {
    let mut client = NodeServiceClient::connect(relay.to_string()).await.unwrap();
    let start = StartStreamSearch {
        vector_field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        vector,
        allow_partial_results: true,
        ..Default::default()
    };
    let payload = Some(stream_search_request::Payload::Start(start));
    let (_open, rx) = {
        let (tx, rx) = mpsc::channel(1);
        tx.send(StreamSearchRequest { payload }).await.unwrap();
        (tx, rx)
    };
    let answer = client.stream_search(ReceiverStream::new(rx)).await;
    let mut answer = answer.unwrap().into_inner();
    while let Some(message) = answer.message().await.unwrap() {
        if let Some(stream_search_response::Payload::Summary(end)) = message.payload {
            return end;
        }
    }
    panic!("no summary");
}

/// Two answers of a relay read the same data when their versions agree. One
/// without a child has none, so it agrees with no other, not even with one
/// that lost the same child.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_that_lost_a_child_states_no_version() {
    let vectors = unit_vectors(8, DIM, 0x510_0347);
    let (shift, scale) = fit_calibration(DIM, BIT_WIDTH, &vectors);
    let faults = Faults::default();
    let mut children = Vec::new();
    for (shard, rows) in vectors.chunks(4 * DIM).enumerate() {
        let mut index = seeded_index(DIM, BIT_WIDTH, &shift, &scale);
        index.add(rows, DIM).unwrap();
        let config = NodeConfig {
            slot_offset: 4 * shard as u64,
            ..stated_embedding(TEST_MODEL, DIM)
        };
        let node = NodeServiceImpl::new(Some(index), config);
        let faults = if shard == 1 {
            faults.clone()
        } else {
            Faults::default()
        };
        children.push(serve_faulty(node, faults).await.0);
    }
    let (relay, _, _server) = start_relay(children).await;
    let query = vectors[..DIM].to_vec();
    let whole = summary(&relay, query.clone()).await;
    assert!(!whole.data_version.is_empty());
    assert_eq!(
        whole.data_version,
        summary(&relay, query.clone()).await.data_version
    );
    faults.refuse("StreamSearch", Code::Unavailable);
    let partial = summary(&relay, query).await;
    assert_eq!(partial.coverage.unwrap().shards_missing, 1);
    assert!(partial.data_version.is_empty());
}
