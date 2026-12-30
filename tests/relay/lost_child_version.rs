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
/// without a child therefore agrees with one that lost the same child, and with no
/// other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_that_lost_a_child_states_the_version_of_the_others() {
    let vectors = unit_vectors(8, DIM, 0x510_0347);
    let (shift, scale) = fit_calibration(DIM, BIT_WIDTH, &vectors);
    let faults: [Faults; 2] = Default::default();
    let mut children = Vec::new();
    for (shard, rows) in vectors.chunks(4 * DIM).enumerate() {
        let mut index = seeded_index(DIM, BIT_WIDTH, &shift, &scale);
        index.add(rows, DIM).unwrap();
        let config = NodeConfig {
            slot_offset: 4 * shard as u64,
            ..stated_embedding(TEST_MODEL, DIM)
        };
        let node = NodeServiceImpl::new(Some(index), config);
        children.push(serve_faulty(node, faults[shard].clone()).await.0);
    }
    let (relay, _, _server) = start_relay(children).await;
    let query = vectors[..DIM].to_vec();
    let whole = summary(&relay, query.clone()).await;
    assert!(!whole.data_version.is_empty());
    assert_eq!(
        whole.data_version,
        summary(&relay, query.clone()).await.data_version
    );
    let mut without = Vec::new();
    for lost in &faults {
        lost.refuse("StreamSearch", Code::Unavailable);
        let partial = summary(&relay, query.clone()).await;
        let again = summary(&relay, query.clone()).await;
        lost.heal();
        assert_eq!(partial.coverage.unwrap().shards_missing, 1);
        assert!(!partial.data_version.is_empty());
        assert_eq!(partial.data_version, again.data_version);
        without.push(partial.data_version);
    }
    assert_ne!(without[0], without[1]);
    assert!(!without.contains(&whole.data_version));
}
