//! A copy that is begun from one primary and goes on with the next.

use super::*;
use crate::node_agent::lifecycle_tests::{channel_to, ScriptedPlane};
use crate::node_agent::split::retry_tests::{agent_with, directory, filled, keyed, ROWS};
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::cluster_control_server::ClusterControlServer;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{AddDocumentsRequest, GetDocumentsRequest, StoredDocument};

/// Its rows have the ids from [`ROWS`] on.
async fn add(addr: &str, texts: [&str; 2]) {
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

async fn documents_of(node: &NodeServiceImpl) -> Vec<StoredDocument> {
    let request = GetDocumentsRequest {
        doc_ids: (0..ROWS + 2).collect(),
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
/// logs have the same length, so neither the clock nor the counts tell.
#[tokio::test]
async fn a_copy_begun_from_a_lost_primary_starts_again_from_the_next() {
    let dir = directory("next-primary");
    let (_a, a_addr, _a_server) = filled(dir.join("a")).await;
    let (b, b_addr, _b_server) = filled(dir.join("b")).await;
    add(&a_addr, ["one of a", "two of a"]).await;
    add(&b_addr, ["one of b", "two of b"]).await;
    let agent = agent_with(&dir, "c", "http://127.0.0.1:1", Vec::new());
    let plan = ClusterPlan::default();
    let mut copied = Vec::new();
    for (node_id, addr) in [("a", a_addr), ("b", b_addr.clone())] {
        let (action, source) = copy_from(node_id, &addr);
        // The second time goes on with what is there.
        for _ in 0..2 {
            let node = agent.install_copy(&action, &source, &plan).await.unwrap();
            assert_eq!(agent.catch_up("s0", &source.addr, 3).await, Ok(0));
            copied.push(documents_of(&node).await);
        }
    }
    let documents = documents_of(&b).await;
    assert_eq!(documents.len(), ROWS as usize + 2);
    assert_eq!(copied[2..], [documents.clone(), documents]);
    assert_ne!(copied[0], copied[2]);
    let installs = agent.inner.stats.installs.load(Ordering::Relaxed);
    assert_eq!(installs, 2);

    // An install that does not come to its end leaves nothing to go on with.
    let (action, source) = copy_from("a", "http://127.0.0.1:1");
    let stopped = agent.install_copy(&action, &source, &plan).await.err();
    assert!(stopped.unwrap().contains("install from"));
    let (action, source) = copy_from("b", &b_addr);
    agent.install_copy(&action, &source, &plan).await.unwrap();
    let installs = agent.inner.stats.installs.load(Ordering::Relaxed);
    assert_eq!(installs, 3);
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
    let (action, source) = copy_from("a", &a_addr);
    let before = ClusterPlan::default();
    let node = agent.install_copy(&action, &source, &before).await.unwrap();
    add(&agent.shard_addr("s0").unwrap(), ["one of c", "two of c"]).await;
    let rows = documents_of(&node).await;
    assert_eq!(rows.len(), ROWS as usize + 2);
    let forget = |placed: &mut PlacedShard| placed.image_of.clear();
    agent.update_placed("s0", forget).unwrap();

    let primary = ShardReplicaState {
        node_id: "c".into(),
        role: ShardReplicaRole::Primary as i32,
        ..source.clone()
    };
    let plan = ClusterPlan {
        replicas: vec![source.clone(), primary],
        ..Default::default()
    };
    let node = agent.install_copy(&action, &source, &plan).await.unwrap();
    assert_eq!(documents_of(&node).await, rows);
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Another image is to go over the ready copy of `c`. The plane could make it
/// the primary meanwhile, or has done so since the round began.
#[tokio::test]
async fn a_ready_copy_is_withdrawn_before_another_image_goes_over_it() {
    use ShardReplicaRole::{Primary, Replica};
    let dir = directory("withdrawn");
    let (_a, a_addr, _a_server) = filled(dir.join("a")).await;
    let plane = ScriptedPlane::new(0, &[60_000]);
    let agent = agent_with(&dir, "c", "http://plane.invalid", Vec::new());
    let ask = |plane: &ScriptedPlane| {
        let channel = channel_to(ClusterControlServer::new(plane.clone()));
        *agent.inner.control.lock().unwrap() = Some(ClusterControlClient::new(channel));
    };
    ask(&plane);
    agent.register().await.unwrap();
    let (action, source) = copy_from("a", &a_addr);
    let old_plan = ClusterPlan::default();
    let copied = agent.install_copy(&action, &source, &old_plan).await;
    copied.unwrap();
    let is_ready = |placed: &mut PlacedShard| placed.ready = true;
    agent.update_placed("s0", is_ready).unwrap();

    let cases = [
        (vec![Primary], vec![]),
        (vec![Replica, Primary], vec![false, true]),
        (vec![Replica, Replica], vec![false]),
    ];
    let (action, source) = copy_from("b", "http://127.0.0.1:1");
    let mut deaf = plane.clone();
    deaf.refused = &["s0"];
    ask(&deaf);
    let refused = agent.install_copy(&action, &source, &old_plan).await;
    assert!(refused.err().unwrap().contains("scripted"));
    let placed = agent.placed("s0").unwrap();
    assert!(placed.installed && placed.ready);
    ask(&plane);
    for (roles, expected) in cases {
        let as_planned = |role: &ShardReplicaRole| ClusterPlan {
            replicas: vec![ShardReplicaState {
                node_id: "c".into(),
                role: *role as i32,
                ..source.clone()
            }],
            ..Default::default()
        };
        *plane.plans.lock().unwrap() = roles.iter().map(as_planned).collect();
        plane.reported.lock().unwrap().clear();
        let installed = agent.install_copy(&action, &source, &old_plan).await;
        let reported = plane.reported.lock().unwrap().clone();
        let reported: Vec<bool> = reported.iter().map(|copy| copy.ready).collect();
        assert_eq!(reported, expected, "{roles:?}");
        let is_primary = roles.last() == Some(&Primary);
        assert_eq!(installed.is_ok(), is_primary, "{roles:?}");
        let placed = agent.placed("s0").unwrap();
        assert_eq!((placed.installed, placed.ready), (is_primary, is_primary));
        assert_eq!(placed.image_of, "a");
    }
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}
