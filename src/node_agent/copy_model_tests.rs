use std::sync::atomic::Ordering;

use crate::node_agent::split::retry_tests::{agent_config, directory, filled, DIM};
use crate::node_agent::NodeAgent;
use crate::pb::{PlacementAction, ShardReplicaState};

/// A node of another model than the source's vectors fetches no image, in
/// no round: its copy stays placed, empty and not ready.
#[tokio::test]
async fn a_node_of_another_model_fetches_no_image() {
    let dir = directory("copy-of-another-model");
    let (_a, a_addr, _a_server) = filled(dir.join("a")).await;
    let mut config = agent_config(&dir, "c", "http://127.0.0.1:1");
    config.template.vector_embedding = Some(crate::harness::embedding("model-b", DIM));
    let agent = NodeAgent::new(config, Vec::new());
    agent.inner.grants.stand_still();
    let action = PlacementAction {
        shard_id: "s0".into(),
        source_node_id: "a".into(),
        target_node_id: "c".into(),
        ..Default::default()
    };
    let source = ShardReplicaState {
        shard_id: "s0".into(),
        node_id: "a".into(),
        addr: a_addr,
        hash_hi: u64::MAX,
        ..Default::default()
    };
    let plan = crate::node_agent::named_plan();
    for _ in 0..2 {
        let refused = agent.install_copy(&action, &source, &plan).await.err();
        let refused = refused.expect("a copy of another model");
        assert!(
            refused.contains(crate::harness::TEST_MODEL) && refused.contains("model-b"),
            "{refused}"
        );
        assert_eq!(agent.inner.stats.installs.load(Ordering::Relaxed), 0);
        let copy = agent.served("s0").expect("the empty copy is placed");
        let request = tonic::Request::new(crate::pb::HealthRequest {});
        let health = crate::pb::node_service_server::NodeService::health(&copy.node, request);
        assert_eq!(health.await.unwrap().into_inner().num_vectors, 0);
        assert!(agent.closed_shards().is_empty());
    }
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}
