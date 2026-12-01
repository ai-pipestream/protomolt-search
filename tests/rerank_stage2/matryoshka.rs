//! The Matryoshka tier rescore ranks a shortlist in one score space or
//! refuses: it never leaves a Stage-1 score among tier scores.

use super::*;
use common::{fit_calibration, unit_vectors};
use pipestream_search::coordinator::CoordinatorServiceImpl;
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

#[tokio::test]
async fn three_shards_rescore_a_shortlist_bit_for_bit_as_one_shard_does() {
    let one = CoordinatorServiceImpl::with_local_nodes(vec![shard(0, ROWS).await]);
    let three = CoordinatorServiceImpl::with_local_nodes(vec![
        shard(0, 2).await,
        shard(2, 3).await,
        shard(5, 1).await,
    ]);
    let expected = one
        .rescore_matryoshka_shortlist(&shortlist(), &query(), FULL_DIM as u32)
        .unwrap();
    let actual = three
        .rescore_matryoshka_shortlist(&shortlist(), &query(), FULL_DIM as u32)
        .unwrap();
    assert_eq!(expected.len(), ROWS);
    assert_eq!(expected[0].0, 2, "the query is row 2's own vector");
    let bits = |rows: &[(u64, f32)]| -> Vec<(u64, u32)> {
        rows.iter()
            .map(|&(id, score)| (id, score.to_bits()))
            .collect()
    };
    assert_eq!(bits(&actual), bits(&expected));
    assert!(
        actual.iter().all(|&(_, score)| score.abs() <= 1.0001),
        "a Stage-1 score survived the rescore: {actual:?}"
    );
}

#[tokio::test]
async fn a_candidate_without_a_live_tier_row_refuses_by_id() {
    let node = shard(0, ROWS).await;
    let coordinator = CoordinatorServiceImpl::with_local_nodes(vec![Arc::clone(&node)]);
    let mut unknown = shortlist();
    unknown.push((99, STAGE1));
    let refused = coordinator
        .rescore_matryoshka_shortlist(&unknown, &query(), FULL_DIM as u32)
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert!(
        refused
            .message()
            .contains("candidate 99 has no live tier-16 row"),
        "{}",
        refused.message()
    );

    NodeLink::local(node)
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![3],
            ..Default::default()
        })
        .await
        .unwrap();
    let refused = coordinator
        .rescore_matryoshka_shortlist(&shortlist(), &query(), FULL_DIM as u32)
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert!(
        refused
            .message()
            .contains("candidate 3 has no live tier-16 row"),
        "{}",
        refused.message()
    );
}

#[tokio::test]
async fn a_remote_shard_refuses_the_tier_rescore_instead_of_being_skipped() {
    let local = shard(0, 2).await;
    let (address, server) =
        pipestream_search::harness::serve_node((*shard(2, 4).await).clone()).await;
    let remote_only = CoordinatorServiceImpl::new(vec![address.clone()]);
    let refused = remote_only
        .rescore_matryoshka_shortlist(&shortlist(), &query(), FULL_DIM as u32)
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert!(
        refused
            .message()
            .contains(&format!("shard 0 at {address} is remote")),
        "{}",
        refused.message()
    );
    drop(local);
    server.abort();
}
