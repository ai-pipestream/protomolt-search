//! `SearchRequest.shard_beam_multiple`: a shard whose reply of a beam
//! narrower than `k` is full and still reaches the answer's last row says
//! so with `QUERY_ISSUE_REASON_SHARD_BEAM_FULL`; shards that each hold their
//! share of the answer say nothing.

use super::*;
use pipestream_search::pb::{QueryIssueReason, QueryStatus, SearchRequest, SearchResponse};

const ROWS: usize = 1_500;
const K: u32 = 200;

fn at(shard: usize) -> NodeConfig {
    NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(fixtures::DIM),
        slot_offset: (shard * ROWS) as u64,
        ..Default::default()
    }
}

fn normalized(mut v: Vec<f32>) -> Vec<f32> {
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    v.iter_mut().for_each(|x| *x /= norm);
    v
}

/// Rows close to `centre`: the centre plus a little of a random direction.
fn near(centre: &[f32], seed: u64) -> Vec<f32> {
    let dim = fixtures::DIM;
    let noise = unit_vectors(ROWS, dim, seed);
    noise
        .chunks_exact(dim)
        .flat_map(|n| normalized(centre.iter().zip(n).map(|(c, n)| c + 0.3 * n).collect()))
        .collect()
}

/// Two graph shards holding `rows[0]` and `rows[1]`, and a coordinator over them.
async fn two_shards(
    rows: [Vec<f32>; 2],
) -> (
    CoordinatorServiceImpl,
    Vec<tokio::task::JoinHandle<Result<(), tonic::transport::Error>>>,
) {
    let mut addrs = Vec::new();
    let mut handles = Vec::new();
    for (shard, vectors) in rows.iter().enumerate() {
        let mut index = fixtures::graph_index();
        index.add(vectors, fixtures::DIM).unwrap();
        index.prepare().unwrap();
        let (addr, handle) = start_node(index, at(shard)).await;
        addrs.push(addr);
        handles.push(handle);
    }
    let coordinator = CoordinatorServiceImpl::new(addrs)
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
    (coordinator, handles)
}

async fn search(coordinator: &CoordinatorServiceImpl, q: &[f32], multiple: f32) -> SearchResponse {
    let ask = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k: K,
        vector: q.to_vec(),
        shard_beam_multiple: Some(multiple),
        ..Default::default()
    };
    coordinator
        .search(Request::new(ask))
        .await
        .unwrap()
        .into_inner()
}

/// The shards the answer names as full.
fn full_shards(answer: &SearchResponse) -> Vec<u32> {
    let full = QueryIssueReason::ShardBeamFull as i32;
    let issues = answer.issues.iter().filter(|issue| issue.reason == full);
    issues.filter_map(|issue| issue.shard).collect()
}

fn query(q: u64) -> Vec<f32> {
    unit_vectors(1, fixtures::DIM, 0x5EED_BEA0 + q)
}

/// Every row near the query sits on shard 0. At a multiple of 1.5 each
/// shard walks a beam of 150 for k = 200, so shard 0 returns a full beam
/// that all makes the answer and is named; shard 1 is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_holding_the_answer_past_its_beam_is_named() {
    for q in 0..4 {
        let centre = query(q);
        let rows = [
            near(&centre, 0xC105_E000 + q),
            unit_vectors(ROWS, fixtures::DIM, 0xFA2_0000 + q),
        ];
        let (coordinator, _handles) = two_shards(rows).await;
        let answer = search(&coordinator, &centre, 1.5).await;
        assert_eq!(answer.hits.len(), K as usize, "q{q}");
        assert_eq!(full_shards(&answer), vec![0], "q{q}");
        assert_eq!(answer.status, QueryStatus::Warn as i32, "q{q}");
        // A beam of k * 4 * 1/2 = 400 holds the whole answer: nothing to say.
        let wide = search(&coordinator, &centre, 4.0).await;
        assert!(full_shards(&wide).is_empty(), "q{q}: {:?}", wide.issues);
    }
}

/// The rows are spread evenly over both shards: each holds about half of
/// the answer, under its beam of 150, and neither is named.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shards_holding_their_share_are_not_named() {
    let corpus = unit_vectors(2 * ROWS, fixtures::DIM, 0xE7E2_0001);
    let rows = [
        corpus[..ROWS * fixtures::DIM].to_vec(),
        corpus[ROWS * fixtures::DIM..].to_vec(),
    ];
    let (coordinator, _handles) = two_shards(rows).await;
    for q in 0..8 {
        let answer = search(&coordinator, &query(q), 1.5).await;
        assert_eq!(answer.hits.len(), K as usize, "q{q}");
        assert!(full_shards(&answer).is_empty(), "q{q}: {:?}", answer.issues);
        assert_eq!(answer.status, QueryStatus::Success as i32, "q{q}");
    }
}
