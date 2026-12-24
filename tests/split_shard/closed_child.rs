//! One placed shard that does not open at a restart: the other opens and
//! serves, the plane learns the closed one by name and routes nothing new
//! to it, and a search that accepts a partial answer names it as lost.

use super::collections::{reconcile_collection, split_ready};
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_that_does_not_open_leaves_the_other_serving() {
    let root = tempdir("closed-child");
    let data_dir = root.join("a-data");
    let dir = root.join("c0");
    std::fs::create_dir_all(&dir).unwrap();
    let ready = split_ready(&dir, &data_dir, "books").await;
    ready.agent.run_once().await.unwrap();
    let mut served = ready.agent.shard_ids();
    served.sort();
    assert_eq!(served, ["s0-0", "s0-1"]);
    ready.agent.stop();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let record = data_dir.join("collection/books/shards/s0-0/placed.toml");
    std::fs::write(&record, "not toml [[[").unwrap();

    let agent = ready.agent_again();
    assert_eq!(agent.open_placed().await.unwrap(), ["s0-1"]);
    let closed = agent.closed_shards();
    assert_eq!(closed.keys().collect::<Vec<_>>(), ["s0-0"]);
    assert!(closed["s0-0"].reason.contains("placed.toml"), "{closed:?}");
    agent.register().await.unwrap();
    assert_eq!(agent.report_all().await.unwrap(), 1, "the open child");

    let plan = reconcile_collection(&ready.control, "books").await;
    let state = |id: &str| {
        let replica = plan.replicas.iter().find(|r| r.shard_id == id).unwrap();
        (replica.ready, replica.closed.contains("placed.toml"))
    };
    assert_eq!(state("s0-0"), (false, true), "{plan:?}");
    assert_eq!(state("s0-1"), (true, false), "{plan:?}");

    let answer = SearchService::bm25_search(
        &ready.coordinator,
        Request::new(Bm25SearchRequest {
            text: "court".into(),
            k: 30,
            analysis: Some(body_spec()),
            allow_partial_results: Some(true),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(
        answer.status,
        pipestream_search::pb::QueryStatus::Warn as i32
    );
    assert!(!answer.hits.is_empty());
    let lost: Vec<_> = answer.issues.iter().map(|issue| issue.shard).collect();
    assert_eq!(lost, [Some(0)], "{:?}", answer.issues);
    agent.stop();
}
