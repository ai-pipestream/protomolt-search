//! The Matryoshka tier rescore ranks a shortlist in one score space or
//! refuses: it never leaves a Stage-1 score among tier scores, and the
//! shard layout (in-process, remote, behind a relay) never moves a score.

use std::time::{Instant, SystemTime, UNIX_EPOCH};

use super::*;
use crate::tap::{Tap, PATIENCE};
use common::{fit_calibration, unit_vectors};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::{serve_node, start_relay};
use pipestream_search::link::NodeLink;
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::{AddVectorsRequest, DeleteDocumentsRequest};
use tonic::Code;

const ACTIVE_DIM: usize = 8;
const FULL_DIM: usize = 16;
const ROWS: usize = 6;
/// A Stage-1 score no normalized tier dot product can equal.
const STAGE1: f32 = 100.0;

fn corpus() -> Vec<f32> {
    unit_vectors(ROWS, FULL_DIM, 0x0247_0016)
}

/// One shard holding `rows` of the corpus, its first row at `slot_offset`.
async fn shard(slot_offset: usize, rows: usize) -> Arc<NodeServiceImpl> {
    let node = Arc::new(NodeServiceImpl::new(
        None,
        NodeConfig {
            vector_embedding: pipestream_search::harness::test_embedding(FULL_DIM),
            slot_offset: slot_offset as u64,
            matryoshka_prefix_dims: vec![ACTIVE_DIM as u32, FULL_DIM as u32],
            matryoshka_active_dim: Some(ACTIVE_DIM as u32),
            ..Default::default()
        },
    ));
    let sample = unit_vectors(8, ACTIVE_DIM, 99);
    let (shift, scale) = fit_calibration(ACTIVE_DIM, 4, &sample);
    let mut link = NodeLink::local(Arc::clone(&node));
    link.configure_vector_backend(pipestream_search::harness::embedded_backend_request(
        ACTIVE_DIM, 4, &shift, &scale,
    ))
    .await
    .unwrap();
    link.add_vectors(tokio_stream::iter(vec![AddVectorsRequest {
        materialized_rows: Vec::new(),
        vectors: corpus()[slot_offset * FULL_DIM..(slot_offset + rows) * FULL_DIM].to_vec(),
        dim: FULL_DIM as u32,
    }]))
    .await
    .unwrap();
    node
}

/// Every row as a candidate, each with a Stage-1 score from another space.
fn shortlist() -> Vec<(u64, f32)> {
    (0..ROWS as u64)
        .map(|id| (id, STAGE1 + id as f32))
        .collect()
}

fn query() -> Vec<f32> {
    corpus()[2 * FULL_DIM..3 * FULL_DIM].to_vec()
}

/// The whole shortlist rescored through `coordinator`, as ids and
/// score bits.
async fn rescored(coordinator: &CoordinatorServiceImpl) -> Vec<(u64, u32)> {
    let rows = coordinator
        .rescore_matryoshka_shortlist(&shortlist(), &query(), FULL_DIM as u32, 0)
        .await
        .unwrap();
    assert!(
        rows.iter().all(|&(_, score)| score.abs() <= 1.0001),
        "a Stage-1 score survived the rescore: {rows:?}"
    );
    rows.into_iter()
        .map(|(id, score)| (id, score.to_bits()))
        .collect()
}

/// The corpus split over three shards.
async fn three_shards() -> Vec<Arc<NodeServiceImpl>> {
    let mut nodes = Vec::new();
    for (slot_offset, rows) in [(0, 2), (2, 3), (5, 1)] {
        nodes.push(shard(slot_offset, rows).await);
    }
    nodes
}

#[tokio::test]
async fn three_shards_rescore_a_shortlist_bit_for_bit_as_one_shard_does() {
    let one = CoordinatorServiceImpl::with_local_nodes(vec![shard(0, ROWS).await])
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
    let three = CoordinatorServiceImpl::with_local_nodes(three_shards().await)
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
    let expected = rescored(&one).await;
    assert_eq!(expected.len(), ROWS);
    assert_eq!(expected[0].0, 2, "the query is row 2's own vector");
    assert_eq!(rescored(&three).await, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_and_relayed_shards_rescore_bit_for_bit_as_in_process_shards_do() {
    let nodes = three_shards().await;
    let mut addrs = Vec::new();
    let mut servers = Vec::new();
    for node in &nodes {
        let (addr, server) = serve_node((**node).clone()).await;
        addrs.push(addr);
        servers.push(server);
    }
    let (relay_addr, _relay, relay_server) = start_relay(addrs[..2].to_vec()).await;
    let expected = rescored(
        &CoordinatorServiceImpl::with_local_nodes(nodes)
            .with_vector_field("vector", pipestream_search::harness::TEST_MODEL),
    )
    .await;
    assert_eq!(expected.len(), ROWS);
    assert_eq!(expected[0].0, 2, "the query is row 2's own vector");
    let remote = CoordinatorServiceImpl::new(addrs.clone())
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
    assert_eq!(rescored(&remote).await, expected, "three remote shards");
    let relayed = CoordinatorServiceImpl::new(vec![relay_addr, addrs[2].clone()])
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
    assert_eq!(
        rescored(&relayed).await,
        expected,
        "two shards behind a relay"
    );
    relay_server.abort();
    for server in servers {
        server.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_candidate_without_a_live_tier_row_refuses_by_id_local_or_remote() {
    let node = shard(0, ROWS).await;
    let (address, server) = serve_node((*node).clone()).await;
    let layouts = [
        (
            "local",
            CoordinatorServiceImpl::with_local_nodes(vec![Arc::clone(&node)])
                .with_vector_field("vector", pipestream_search::harness::TEST_MODEL),
        ),
        (
            "remote",
            CoordinatorServiceImpl::new(vec![address])
                .with_vector_field("vector", pipestream_search::harness::TEST_MODEL),
        ),
    ];
    let refuses = |missing: u64, refused: tonic::Status| {
        assert_eq!(refused.code(), Code::FailedPrecondition);
        let expected = format!("candidate {missing} has no live tier-16 row");
        assert!(
            refused.message().contains(&expected),
            "{}",
            refused.message()
        );
    };
    let mut unknown = shortlist();
    unknown.push((99, STAGE1));
    for (_, coordinator) in &layouts {
        let refused = coordinator
            .rescore_matryoshka_shortlist(&unknown, &query(), FULL_DIM as u32, 0)
            .await
            .unwrap_err();
        refuses(99, refused);
    }
    NodeLink::local(node)
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![3],
            ..Default::default()
        })
        .await
        .unwrap();
    for (_, coordinator) in &layouts {
        let refused = coordinator
            .rescore_matryoshka_shortlist(&shortlist(), &query(), FULL_DIM as u32, 0)
            .await
            .unwrap_err();
        refuses(3, refused);
    }
    server.abort();
}

/// Microseconds since the epoch, `offset_us` from now.
fn deadline_us(offset_us: i64) -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    (now.as_micros() as i64 + offset_us) as u64
}

/// One shard serving the whole corpus with its Matryoshka rescore held
/// at the door, asked directly and through a relay.
struct HeldShard {
    held: Arc<Tap>,
    layouts: [(&'static str, CoordinatorServiceImpl); 2],
    servers: [ServerTask; 2],
    _relay: pipestream_search::relay::RelayService,
}

impl HeldShard {
    async fn start() -> Self {
        let held = Tap::held("RescoreMatryoshka");
        let node = (*shard(0, ROWS).await).clone();
        let service = NodeServiceImpl::into_server(node, pipestream_search::MAX_MESSAGE_BYTES);
        let (address, server) = serve(held.wrap(service)).await;
        let (relay_addr, relay, relay_server) = start_relay(vec![address.clone()]).await;
        let layouts = [
            (
                "direct",
                CoordinatorServiceImpl::new(vec![address])
                    .with_vector_field("vector", pipestream_search::harness::TEST_MODEL),
            ),
            (
                "relayed",
                CoordinatorServiceImpl::new(vec![relay_addr])
                    .with_vector_field("vector", pipestream_search::harness::TEST_MODEL),
            ),
        ];
        Self {
            held,
            layouts,
            servers: [server, relay_server],
            _relay: relay,
        }
    }
}

impl Drop for HeldShard {
    fn drop(&mut self) {
        self.held.release();
        for server in &self.servers {
            server.abort();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_shard_call_carries_the_time_left_direct_or_through_a_relay() {
    let fleet = HeldShard::start().await;
    let mut pending = Vec::new();
    for (asked, (layout, coordinator)) in fleet.layouts.iter().enumerate() {
        let coordinator = coordinator.clone();
        pending.push(tokio::spawn(async move {
            coordinator
                .rescore_matryoshka_shortlist(
                    &shortlist(),
                    &query(),
                    FULL_DIM as u32,
                    deadline_us(60_000_000),
                )
                .await
        }));
        fleet
            .held
            .until("the bounded call", |calls| calls.arrived > asked)
            .await;
        assert!(
            fleet.held.grpc_timeouts()[asked].is_some(),
            "{layout}: the shard call carried no deadline"
        );
    }
    fleet.held.release();
    for (call, (layout, _)) in pending.into_iter().zip(&fleet.layouts) {
        let rows = tokio::time::timeout(PATIENCE, call).await.unwrap().unwrap();
        assert_eq!(rows.unwrap().len(), ROWS, "{layout}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_passed_deadline_refuses_as_deadline_exceeded_direct_or_through_a_relay() {
    let fleet = HeldShard::start().await;
    for (layout, coordinator) in &fleet.layouts {
        let expired = coordinator
            .rescore_matryoshka_shortlist(&shortlist(), &query(), FULL_DIM as u32, deadline_us(-1))
            .await
            .unwrap_err();
        assert_eq!(
            expired.code(),
            Code::DeadlineExceeded,
            "{layout}: {expired:?}"
        );
    }
    assert_eq!(
        fleet.held.calls().arrived,
        0,
        "an expired deadline asks no shard"
    );
    for (layout, coordinator) in &fleet.layouts {
        let started = Instant::now();
        let refused = coordinator
            .rescore_matryoshka_shortlist(
                &shortlist(),
                &query(),
                FULL_DIM as u32,
                deadline_us(300_000),
            )
            .await
            .unwrap_err();
        assert_eq!(
            refused.code(),
            Code::DeadlineExceeded,
            "{layout}: {refused:?}"
        );
        assert!(
            started.elapsed() < PATIENCE,
            "{layout} waited out the held shard"
        );
    }
}
