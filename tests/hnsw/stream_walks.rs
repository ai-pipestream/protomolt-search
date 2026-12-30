//! `--stream-hnsw`: whether a streaming coordinator streams graph walks. The
//! rows are the same either way; which RPC each shard is asked says which
//! route ran, and a `Query` receipt says why.

use super::seeded_cap::{identified_coordinator, identified_node, IDENTIFIED};
use super::*;
use crate::common::faulty_node::Faults;
use pipestream_search::pb::{DenseExecutionShape, DenseUnaryReason, SearchRequest};

const K: u32 = 20;

/// The calls that asked the shard behind `faults` for one answer, and those
/// that opened a stream on it, since the last look.
struct Calls<'a> {
    faults: &'a Faults,
    seen: (usize, usize),
}

impl Calls<'_> {
    fn since(&mut self) -> (usize, usize) {
        let now = (
            self.faults.calls("SearchShard"),
            self.faults.calls("StreamSearch"),
        );
        let last = std::mem::replace(&mut self.seen, now);
        (now.0 - last.0, now.1 - last.1)
    }
}

fn bits(rows: impl Iterator<Item = (u64, f32)>) -> Vec<(u64, u32)> {
    rows.map(|(id, score)| (id, score.to_bits())).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn walks_stream_only_when_asked_to_and_exhaustive_scans_always_do() {
    let faults = Faults::default();
    let rows: Vec<usize> = (0..2 * IDENTIFIED).collect();
    let (first, second) = rows.split_at(IDENTIFIED);
    let addrs = vec![
        identified_node(first, 0, faults.clone()).await,
        identified_node(second, IDENTIFIED, Faults::default()).await,
    ];
    let unary = identified_coordinator(addrs).with_stream_search(false);
    let streaming = unary
        .clone()
        .with_stream_search(true)
        .with_stream_hnsw(true);
    let vector = unit_vectors(1, DIM, 0x5EED_0A11);
    let mut calls = Calls {
        faults: &faults,
        seen: (0, 0),
    };
    calls.since();

    let mut answers = Vec::new();
    for (coordinator, asked, shape, reason) in [
        (
            unary,
            (1, 0),
            DenseExecutionShape::Unary,
            DenseUnaryReason::StreamingDisabled,
        ),
        (
            streaming.clone().with_stream_hnsw(false),
            (1, 0),
            DenseExecutionShape::Unary,
            DenseUnaryReason::HnswWalk,
        ),
        (
            streaming.clone().with_stream_hnsw(true),
            (0, 1),
            DenseExecutionShape::Streaming,
            DenseUnaryReason::Unspecified,
        ),
    ] {
        let plain = SearchRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            k: K,
            vector: vector.clone(),
            ..Default::default()
        };
        let searched = coordinator.search(Request::new(plain)).await.unwrap();
        assert_eq!(calls.since(), asked, "Search, {reason:?}");
        let request = dense_request(&vector, K, DenseExecutionMode::Balanced);
        let queried = query(&coordinator, request).await.unwrap();
        assert_eq!(calls.since(), asked, "Query, {reason:?}");
        let receipt = queried.dense_execution.unwrap();
        assert_eq!(receipt.techniques[0].technique(), DenseTechnique::HnswWalk);
        assert_eq!((receipt.shape(), receipt.unary_reason()), (shape, reason));
        let searched = searched.into_inner().hits;
        answers.push(bits(searched.iter().map(|hit| (hit.vector_id, hit.score))));
        answers.push(bits(queried.hits.iter().map(|hit| (hit.doc_id, hit.score))));
    }
    assert_eq!(answers[0].len(), K as usize);
    assert!(answers.iter().all(|answer| *answer == answers[0]));

    // An exhaustive scan of the same shards walks nothing, so it streams.
    let coordinator = streaming.with_stream_hnsw(false);
    let request = dense_request(&vector, K, DenseExecutionMode::Exhaustive);
    let receipt = query(&coordinator, request).await.unwrap().dense_execution;
    assert_eq!(calls.since(), (0, 1));
    assert_eq!(receipt.unwrap().shape(), DenseExecutionShape::Streaming);
    let every_row = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k: K,
        vector,
        enumerate_all: true,
        ..Default::default()
    };
    coordinator.search(Request::new(every_row)).await.unwrap();
    assert_eq!(calls.since(), (0, 1));
}

/// A coordinator built without any HNSW setting streams graph walks and
/// offers the shards to widen together. One that answers once per shard
/// still widens a walk that has not settled, as the streamed walk does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_without_hnsw_settings_streams_walks_and_widens_them() {
    use super::widen_together::{ask, search, shard};
    let shards = [
        shard("default_path", 0, None).await,
        shard("default_path", 1, None).await,
    ];
    let addrs: Vec<String> = shards.iter().map(|shard| shard.addr.clone()).collect();
    let coordinator = identified_coordinator(addrs.clone());
    const QUERIES: u64 = 20;
    for q in 0..QUERIES {
        assert_eq!(search(&coordinator, ask(q, K)).await.hits.len(), K as usize);
    }
    for (i, shard) in shards.iter().enumerate() {
        let faults = &shard.faults;
        assert_eq!(faults.calls("SearchShard"), 0, "shard {i}");
        assert_eq!(faults.calls("StreamSearch"), QUERIES as usize, "shard {i}");
        let starts = faults.starts();
        let offered = starts.iter().filter(|start| start.widen_together.is_some());
        assert_eq!(offered.count(), starts.len(), "shard {i}");
    }
    let request = dense_request(&ask(0, K).vector, K, DenseExecutionMode::Balanced);
    let receipt = query(&coordinator, request).await.unwrap().dense_execution;
    let receipt = receipt.unwrap();
    let shape = (receipt.shape(), receipt.unary_reason());
    assert_eq!(
        shape,
        (
            DenseExecutionShape::Streaming,
            DenseUnaryReason::Unspecified
        )
    );

    let single = identified_coordinator(addrs).with_stream_search(false);
    let mut widened = 0;
    for q in 0..QUERIES {
        widened += usize::from(search(&single, ask(q, K)).await.beam_doublings > 0);
    }
    assert!(widened > 0, "no single-reply walk widened");
}
