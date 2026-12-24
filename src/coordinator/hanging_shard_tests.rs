//! A shard whose node takes the connection and never answers, on a paused
//! clock. The healthy shards are in this process, and a paused clock moves
//! on only when the runtime has nothing left to do and no blocking task
//! runs: once they have answered, and only the hanging shard is awaited.
//! However slow the machine is, no healthy shard runs out of time.

use super::*;
use crate::harness::{build_shards, fit_calibration, test_embedding, unit_vectors, TEST_MODEL};
use crate::node::{NodeConfig, NodeServiceImpl};
use tokio::time::Instant;

const DIM: usize = 32;
const K: u32 = 25;
const SHARD_TIMEOUT: Duration = Duration::from_millis(300);
/// Long past the shard timeout, for a query that no longer keeps to it.
const NEVER: Duration = Duration::from_secs(3_600);

/// Three shards of one corpus, the last of them behind a node that hangs,
/// and the listener that is all there is of that node.
fn fleet() -> (CoordinatorServiceImpl, std::net::TcpListener) {
    let corpus = unit_vectors(600, DIM, 0x5EED_CA11);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let nodes = build_shards(&corpus, DIM, 4, 3, &shift, &scale)
        .into_iter()
        .map(|shard| {
            let config = NodeConfig {
                slot_offset: shard.slot_offset,
                vector_embedding: test_embedding(DIM),
                ..Default::default()
            };
            Arc::new(NodeServiceImpl::new(Some(shard.index), config))
        })
        .collect();
    let mut coordinator =
        CoordinatorServiceImpl::with_local_nodes(nodes).with_vector_field("vector", TEST_MODEL);
    // The kernel completes the connection, and nobody reads from it.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let hanging = format!("http://{}", listener.local_addr().unwrap());
    let link = crate::link::NodeLink::remote(coordinator.connect(&hanging).unwrap());
    let mut links = coordinator.links.lock().unwrap();
    links.insert(hanging.clone(), link);
    drop(links);
    coordinator.node_addrs[2] = hanging;
    (coordinator, listener)
}

fn query() -> Vec<f32> {
    unit_vectors(1, DIM, 0xDEAD_11E5)
}

/// What `query` came to, once it has waited the shard timeout one time:
/// for the hanging shard, and for no other after it.
async fn after_one_shard_timeout<T>(query: impl std::future::Future<Output = T>) -> T {
    let asked = Instant::now();
    let answer = tokio::time::timeout(NEVER, query)
        .await
        .expect("the hanging shard holds the query up for good");
    assert_eq!(asked.elapsed().as_millis(), SHARD_TIMEOUT.as_millis());
    answer
}

#[tokio::test(start_paused = true)]
async fn the_shard_timeout_fires_on_a_hanging_node() {
    let (coordinator, _listener) = fleet();
    let coordinator = coordinator.with_limits(FanoutLimits {
        shard_timeout: SHARD_TIMEOUT,
        ..Default::default()
    });
    let (vector, filters) = (query(), Default::default());
    let search = coordinator.fanout_search("deadline-test", &vector, K, false, &filters);
    let error = after_one_shard_timeout(search)
        .await
        .expect_err("a hanging shard must trip the shard timeout");
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");
    assert!(
        error.message().contains("shard 2") && error.message().contains("the shard timeout"),
        "unexpected error: {error}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_hanging_node_is_left_out_of_an_answer_that_may_be_partial() {
    use crate::pb::{QueryCoverage, QueryIssueReason, QueryStatus};
    let (coordinator, _listener) = fleet();
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        vector: query(),
        k: K,
        allow_partial_results: Some(true),
        shard_timeout_ms: Some(SHARD_TIMEOUT.as_millis() as u32),
        ..Default::default()
    };
    let answer = after_one_shard_timeout(coordinator.search(Request::new(request.clone())))
        .await
        .expect("the request accepts an answer without the hanging shard")
        .into_inner();
    assert_eq!(answer.status, QueryStatus::Warn as i32);
    assert_eq!(
        answer.coverage,
        Some(QueryCoverage {
            shards_planned: 3,
            shards_complete: 2,
            shards_partial: 0,
            shards_missing: 1,
            timed_out: true,
        })
    );
    let issues: Vec<_> = answer
        .issues
        .iter()
        .map(|issue| (issue.reason, issue.shard, issue.target.as_str()))
        .collect();
    let timed_out = QueryIssueReason::ShardTimeout as i32;
    let hanging = coordinator.node_addrs[2].as_str();
    assert_eq!(issues, vec![(timed_out, Some(2), hanging)]);

    // The rows are the best of the two shards that answered.
    let mut healthy = coordinator.clone();
    healthy.node_addrs.truncate(2);
    let whole = healthy.search(Request::new(request)).await.unwrap();
    assert_eq!(answer.hits.len(), K as usize);
    assert_eq!(answer.hits, whole.into_inner().hits);
}
