//! A copy that is begun from one primary and goes on with the next.

use super::*;
use crate::harness::unit_vectors;
use crate::node_agent::lifecycle_tests::channel_to;
use crate::node_agent::split::retry_tests::{
    agent_with, copied, directory, empty, filled, keyed, DIM, ROWS,
};
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{AddDocumentsRequest, AddVectorsRequest, GetDocumentsRequest, StoredDocument};

#[path = "image_tests.rs"]
mod image;
#[path = "copy_model_tests.rs"]
mod model;

/// Whole rows, with the ids from [`ROWS`] on.
async fn add(addr: &str, texts: [&str; 2]) {
    add_documents(addr, texts).await;
    add_vectors(addr, texts).await;
}

/// Documents that go on waiting for their vectors.
async fn add_documents(addr: &str, texts: [&str; 2]) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let documents = texts.map(|text| AddDocumentsRequest {
        text: text.into(),
        analysis: Some(crate::analyzer::body_spec()),
        ..Default::default()
    });
    let keys = texts.map(|text| text.as_bytes().to_vec());
    let documents = keyed(documents.into(), &keys);
    client.add_documents(documents).await.unwrap();
}

async fn add_vectors(addr: &str, texts: [&str; 2]) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let keys = texts.map(|text| text.as_bytes().to_vec());
    let vectors = [ROWS, ROWS + 1].map(|row| AddVectorsRequest {
        vectors: unit_vectors(1, DIM, row),
        dim: DIM as u32,
        embedding_model: crate::harness::TEST_MODEL.into(),
        ..Default::default()
    });
    let vectors = crate::harness::beside(&client, keyed(vectors.into(), &keys)).await;
    client.add_vectors(vectors).await.unwrap();
}

/// The documents of `node`, up to the ids that the tests here give: those of
/// [`ROWS`] and up to sixteen more.
async fn documents_of(node: &NodeServiceImpl) -> Vec<StoredDocument> {
    let request = GetDocumentsRequest {
        doc_ids: (0..ROWS + 16).collect(),
        ..Default::default()
    };
    let answer = NodeService::get_documents(node, Request::new(request)).await;
    answer.unwrap().into_inner().documents
}

/// The action by which `c` copies `s0`, and the plane's record of the source.
fn copy_from(node_id: &str, addr: &str) -> (PlacementAction, ShardReplicaState) {
    let action = PlacementAction {
        shard_id: "s0".into(),
        source_node_id: node_id.into(),
        target_node_id: "c".into(),
        ..Default::default()
    };
    let source = ShardReplicaState {
        shard_id: "s0".into(),
        node_id: node_id.into(),
        addr: addr.into(),
        hash_hi: u64::MAX,
        ..Default::default()
    };
    (action, source)
}

/// `a` got two rows that `b` lacks, and `b` two others when it took over. The
/// logs have the same length, so neither the clock nor the counts tell. `c` copied
/// `a`, so its rows include two that `b` lacks: no image of `b` goes over them, and
/// the refusal names the way out (`old_copy_tests` follows that way).
#[tokio::test]
async fn a_copy_begun_from_a_lost_primary_keeps_its_rows_from_the_next() {
    let dir = directory("next-primary");
    let (_a, a_addr, _a_server) = filled(dir.join("a")).await;
    let (b, b_addr, _b_server) = copied(dir.join("b"), &a_addr).await;
    add(&a_addr, ["one of a", "two of a"]).await;
    add(&b_addr, ["one of b", "two of b"]).await;
    let agent = agent_with(&dir, "c", "http://127.0.0.1:1", Vec::new());
    let plan = crate::node_agent::named_plan();
    let (action, source) = copy_from("a", &a_addr);
    // The second time goes on with what is there.
    let mut copied = Vec::new();
    for _ in 0..2 {
        let node = agent.install_copy(&action, &source, &plan).await.unwrap();
        let caught_up = agent.catch_up("s0", &source, 3, None);
        assert_eq!(caught_up.await.map(|behind| behind.clocks), Ok(0));
        copied.push(documents_of(&node).await);
    }
    assert_eq!(copied[0], copied[1]);
    assert_ne!(copied[0], documents_of(&b).await);

    let (action, source) = copy_from("b", &b_addr);
    for _ in 0..2 {
        let refused = agent
            .install_copy(&action, &source, &plan)
            .await
            .err()
            .unwrap();
        assert!(refused.contains("give-up-copy"), "{refused}");
        let node = agent.served("s0").unwrap().node;
        assert_eq!(documents_of(&node).await, copied[0]);
    }
    // A source that does not answer leaves the copy as it is.
    let (action, source) = copy_from("a", "http://127.0.0.1:1");
    let stopped = agent.install_copy(&action, &source, &plan).await.err();
    assert!(stopped.is_some());
    let node = agent.served("s0").unwrap().node;
    assert_eq!(documents_of(&node).await, copied[0]);
    let installs = agent.inner.stats.installs.load(Ordering::Relaxed);
    assert_eq!(installs, 1);
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// `a` is being emptied, and `c` has become the primary with its first report,
/// before it completed the copy. It has rows of its own since. A version that
/// did not note whose image a copy has made that one.
#[tokio::test]
async fn no_image_goes_over_the_rows_of_a_primary() {
    let dir = directory("image-over-a-primary");
    let (_a, a_addr, _a_server) = filled(dir.join("a")).await;
    let agent = agent_with(&dir, "c", "http://127.0.0.1:1", Vec::new());
    crate::node_agent::takeover_report_tests::with_a_plane(&agent);
    let (action, source) = copy_from("a", &a_addr);
    let before = crate::node_agent::named_plan();
    let node = agent.install_copy(&action, &source, &before).await.unwrap();
    let primary = ShardReplicaState {
        node_id: "c".into(),
        role: ShardReplicaRole::Primary as i32,
        ..source.clone()
    };
    let plan = ClusterPlan {
        replicas: vec![source.clone(), primary],
        control_history: crate::node_agent::TEST_STATE.into(),
        ..Default::default()
    };
    agent.settle_moves(&plan).await.unwrap();
    add(&agent.shard_addr("s0").unwrap(), ["one of c", "two of c"]).await;
    let rows = documents_of(&node).await;
    assert_eq!(rows.len(), ROWS as usize + 2);
    let forget = |placed: &mut PlacedShard| placed.image_of.clear();
    agent.update_placed("s0", forget).unwrap();

    let node = agent.install_copy(&action, &source, &plan).await.unwrap();
    assert_eq!(documents_of(&node).await, rows);
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// `c` was the primary for a while, and the plane has no record of its copy any
/// more. It says nothing of who has the primary before the next copy is there. The
/// rows that `c` took as the primary are on no other node: no image of `a` goes over
/// them, and the refusal names the way out.
#[tokio::test]
async fn a_copy_that_has_led_keeps_its_rows_from_an_image() {
    let dir = directory("image-that-follows");
    let (_a, a_addr, _a_server) = filled(dir.join("a")).await;
    let agent = agent_with(&dir, "c", "http://127.0.0.1:1", Vec::new());
    let (action, source) = copy_from("a", &a_addr);
    let none = crate::node_agent::named_plan();
    agent.install_copy(&action, &source, &none).await.unwrap();
    agent.lead(&agent.served("s0").unwrap()).await.unwrap();
    // The plane of this agent is not there: stand in for it.
    agent.served("s0").unwrap().node.stand_in_for_the_plane();
    let addr = agent.shard_addr("s0").unwrap();
    add(&addr, ["one of c", "two of c"]).await;
    assert!(!agent.placed("s0").unwrap().goes_on_from("a"));

    let refused = agent
        .install_copy(&action, &source, &none)
        .await
        .err()
        .unwrap();
    assert!(refused.contains("give-up-copy"), "{refused}");
    let node = agent.served("s0").unwrap().node;
    assert_eq!(documents_of(&node).await.len(), ROWS as usize + 2);
    assert!(!agent.placed("s0").unwrap().goes_on_from("a"));
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}
