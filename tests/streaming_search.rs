//! Streaming-search lossless gate: `fanout_stream_search` — shards hold
//! no final top-k and emit rows at or above the coordinator's relayed floor
//! and their own k-th best — must
//! reproduce the monolithic index's top-k EXACTLY (bitwise scores, same
//! total order) and agree with the collaborative fan-out on the same
//! cluster, with every shard's terminal summary certifying a completed
//! scan.
//!
//! Two cluster shapes: the seeded default cluster (each shard under
//! one 8192-row emission chunk — a single batch per shard, floors
//! moot) and an unseeded multi-chunk cluster (16384 rows per shard =
//! two emission chunks; uncalibrated indexes encode order-independently
//! by construction on the explicit-calibration engine, so bitwise
//! equality holds with no seed at all). Floor RAISES mid-scan are
//! timing-dependent (a fast shard can finish before the first raise
//! lands), so their volume effect is asserted only where it is
//! deterministic: the initial floor, which binds from chunk 0.

mod common;

use common::{monolithic_topk, start_node, unit_vectors, Cluster, BIT_WIDTH, DIM};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::node::NodeConfig;
use pipestream_search::vector::{VectorIndex, EMBEDDED_TURBOVEC};

/// The engine's streaming emission-chunk cadence (8192 rows): shards
/// hold two chunks each, so the stream carries real multi-batch
/// traffic and floors can bind between batches.
const CHUNK: usize = 8192;
const SHARD_ROWS: usize = 2 * CHUNK;
const N_SHARDS: usize = 3;
const N: usize = N_SHARDS * SHARD_ROWS;
const K: u32 = 10;
/// Bytes per record in a batch without parent ids.
const STRIDE: usize = 12;

/// Three unseeded shard nodes spanning two emission chunks each, plus
/// the monolithic reference built the same way. No calibration seed is
/// needed for bitwise agreement: an uncalibrated index is plain
/// TurboQuant, whose encoded bytes are a pure function of the row —
/// independent of batching, insertion order, and which shard holds it.
async fn multi_chunk_cluster() -> (Vec<String>, VectorIndex) {
    let corpus = unit_vectors(N, DIM, 0x5EED_B10C);
    let mut addrs = Vec::new();
    for shard in 0..N_SHARDS {
        let mut index = VectorIndex::create(EMBEDDED_TURBOVEC, DIM, BIT_WIDTH).unwrap();
        index
            .add(
                &corpus[shard * SHARD_ROWS * DIM..(shard + 1) * SHARD_ROWS * DIM],
                DIM,
            )
            .unwrap();
        index.prepare().unwrap();
        let (addr, _handle) = start_node(
            index,
            NodeConfig {
                slot_offset: (shard * SHARD_ROWS) as u64,
                vector_embedding: pipestream_search::harness::test_embedding(DIM),
                ..Default::default()
            },
        )
        .await;
        addrs.push(addr);
    }
    let mut monolithic = VectorIndex::create(EMBEDDED_TURBOVEC, DIM, BIT_WIDTH).unwrap();
    monolithic.add(&corpus, DIM).unwrap();
    monolithic.prepare().unwrap();
    (addrs, monolithic)
}

fn bits(hits: &[pipestream_search::pb::ScoredHit]) -> Vec<(u64, u32)> {
    hits.iter()
        .map(|h| (h.vector_id, h.score.to_bits()))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn streaming_matches_monolithic_and_fanout_exactly() {
    let (addrs, monolithic) = multi_chunk_cluster().await;
    let coordinator = CoordinatorServiceImpl::new(addrs)
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);

    for qi in 0..6u64 {
        let query = unit_vectors(1, DIM, 0x57AE_0000 + qi);
        let streamed = coordinator
            .fanout_stream_search(
                &format!("stream-{qi}"),
                &query,
                K,
                None,
                &Default::default(),
            )
            .await
            .expect("stream fanout");
        let got = bits(&streamed.hits);

        let want = monolithic_topk(&monolithic, &query, K as usize);
        assert_eq!(got, want, "query {qi}: streaming != monolithic");

        let fanout = coordinator
            .fanout_search(
                &format!("classic-{qi}"),
                &query,
                K,
                false,
                &Default::default(),
            )
            .await
            .expect("classic fanout");
        assert_eq!(
            got,
            bits(&fanout.hits),
            "query {qi}: streaming != collaborative fan-out"
        );

        assert_eq!(streamed.summaries.len(), N_SHARDS);
        for (shard, summary) in streamed.summaries.iter().enumerate() {
            assert!(
                summary.certified(),
                "query {qi}: shard {shard} not completed"
            );
            assert_eq!(
                summary.blocks_scanned,
                (SHARD_ROWS / CHUNK) as u64,
                "query {qi}: shard {shard} emission-chunk count"
            );
        }
        // The heap fills immediately (the first batch alone holds far
        // more than k candidates), so a floor is always broadcast.
        assert!(streamed.floors_sent > 0, "query {qi}: no floor broadcast");
    }
}

/// The seeded default cluster (every shard under one emission chunk):
/// streaming answers bitwise-identically to the collaborative fan-out
/// and the monolithic reference there too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn streaming_matches_on_seeded_default_cluster() {
    let cluster = Cluster::start(24_576, 8, true).await;
    let coordinator = CoordinatorServiceImpl::new(cluster.node_addrs.clone())
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);

    for qi in 0..3u64 {
        let query = unit_vectors(1, DIM, 0x5EED_57AE + qi);
        let streamed = coordinator
            .fanout_stream_search(
                &format!("dstream-{qi}"),
                &query,
                K,
                None,
                &Default::default(),
            )
            .await
            .expect("stream fanout");
        let got = bits(&streamed.hits);
        assert_eq!(
            got,
            monolithic_topk(&cluster.monolithic, &query, K as usize),
            "query {qi}: streaming != monolithic"
        );
        let fanout = coordinator
            .fanout_search(
                &format!("dclassic-{qi}"),
                &query,
                K,
                false,
                &Default::default(),
            )
            .await
            .expect("classic fanout");
        assert_eq!(got, bits(&fanout.hits), "query {qi}: streaming != fan-out");
        assert!(streamed.summaries.iter().all(|s| s.certified()));
    }
    cluster.shutdown().await;
}

/// The initial floor binds from block 0 on every shard, so its effect
/// is deterministic: seeding with the k-th best score of an unfloored
/// run returns the identical top-k (ties at the floor survive) while
/// emitting only the rows at or above that floor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn initial_floor_is_deterministic_and_lossless() {
    let (addrs, monolithic) = multi_chunk_cluster().await;
    let coordinator = CoordinatorServiceImpl::new(addrs)
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
    let query = unit_vectors(1, DIM, 0xF100_0001);

    let unfloored = coordinator
        .fanout_stream_search("floor-base", &query, K, None, &Default::default())
        .await
        .expect("unfloored stream");
    let kth = unfloored
        .hits
        .last()
        .expect("k results on a dense corpus")
        .score;

    let floored = coordinator
        .fanout_stream_search("floor-seeded", &query, K, Some(kth), &Default::default())
        .await
        .expect("floored stream");
    assert_eq!(
        bits(&unfloored.hits),
        bits(&floored.hits),
        "a floor at the true k-th best must not change the result"
    );
    // A row at the floor or above is among the best k with its ties, so the
    // shards leave none of them out, and send nothing else.
    let due = monolithic_topk(&monolithic, &query, N)
        .iter()
        .filter(|(_, score)| f32::from_bits(*score) >= kth)
        .count();
    let emitted: u64 = floored.summaries.iter().map(|s| s.emitted).sum();
    assert_eq!(emitted, due as u64);
}

/// A shard cuts to its own best k before it hears of any floor, behind a
/// relay as well: of 16,384 rows it sends a few for each chunk, and the
/// answer is the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_shard_sends_only_rows_among_its_own_best() {
    let (addrs, monolithic) = multi_chunk_cluster().await;
    let (relay, _service, _handle) = pipestream_search::harness::start_relay(addrs.clone()).await;
    for (route, addrs) in [("direct", addrs), ("relayed", vec![relay])] {
        let coordinator = CoordinatorServiceImpl::new(addrs)
            .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
        for qi in 0..4u64 {
            let query = unit_vectors(1, DIM, 0x0BE5_7000 + qi);
            let id = format!("own-{route}-{qi}");
            let streamed = coordinator
                .fanout_stream_search(&id, &query, K, None, &Default::default())
                .await
                .expect("stream fanout");
            // Here every row is a document of its own, so a collapse keeps
            // the same ones, by way of the documents' best rows.
            let collapsed = coordinator
                .fanout_stream_search_collapse(&id, &query, K, &Default::default())
                .await
                .expect("collapse fanout");
            let want = monolithic_topk(&monolithic, &query, K as usize);
            // Each chunk's best k and a few ties.
            let most = (N / CHUNK) as u64 * u64::from(K) * 2;
            for (hits, summaries) in [
                (streamed.hits, streamed.summaries),
                (collapsed.hits, collapsed.summaries),
            ] {
                assert_eq!(bits(&hits), want, "{id}");
                let emitted: u64 = summaries.iter().map(|s| s.emitted).sum();
                assert!(emitted <= most, "{id}: {emitted} rows, at most {most}");
            }
        }
    }
}

/// A number to keep that a scan cannot cut by is refused, by a relay too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bad_number_to_keep_is_refused() {
    use pipestream_search::pb::node_service_client::NodeServiceClient;
    use pipestream_search::pb::{stream_search_request, StartStreamSearch, StreamSearchRequest};

    let (addrs, _monolithic) = multi_chunk_cluster().await;
    let node = addrs[0].clone();
    let (relay, _service, _handle) = pipestream_search::harness::start_relay(addrs).await;
    let numbers = [
        (Some(0), None, false),
        (Some(5), None, true),
        (None, Some(0), true),
        (None, Some(5), false),
    ];
    let at = |addr| numbers.map(|numbers| (addr, numbers));
    for (addr, (keep_rows, keep_parents, collapse_parents)) in
        at(&node).into_iter().chain(at(&relay))
    {
        let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
        let start = StartStreamSearch {
            vector_field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            request_id: "bad-keep".to_string(),
            vector: unit_vectors(1, DIM, 0xBAD),
            keep_rows,
            keep_parents,
            collapse_parents,
            ..Default::default()
        };
        let outbound = tokio_stream::iter(vec![StreamSearchRequest {
            payload: Some(stream_search_request::Payload::Start(start)),
        }]);
        let refused = match client.stream_search(outbound).await {
            Ok(answer) => answer.into_inner().message().await.unwrap_err(),
            Err(refused) => refused,
        };
        assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{refused}");
        let of = keep_rows.map_or("keep_parents", |_| "keep_rows");
        assert!(refused.message().contains(of), "{refused}");
    }
}

/// Protocol errors: a stream that does not open with Start is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stream_without_start_is_refused() {
    use pipestream_search::pb::node_service_client::NodeServiceClient;
    use pipestream_search::pb::{stream_search_request, FloorUpdate, StreamSearchRequest};

    let (addrs, _monolithic) = multi_chunk_cluster().await;
    let mut client = NodeServiceClient::connect(addrs[0].clone()).await.unwrap();
    let outbound = tokio_stream::iter(vec![StreamSearchRequest {
        payload: Some(stream_search_request::Payload::FloorUpdate(FloorUpdate {
            floor: 0.5,
        })),
    }]);
    let mut inbound = client.stream_search(outbound).await.unwrap().into_inner();
    let first = inbound.message().await;
    assert!(
        first.is_err(),
        "a stream opened without Start must error, got {first:?}"
    );
}

/// Over gRPC `Stop` races the end of the scan: either summary is legal, a
/// mixed one is not. That a `Stop` read before the scan ends stops it is
/// pinned by the handler's own tests, which hold the scan open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_stop_ends_in_a_consistent_summary() {
    use pipestream_search::pb::node_service_client::NodeServiceClient;
    use pipestream_search::pb::{
        stream_search_request, stream_search_response, QueryStatus, StartStreamSearch,
        StopStreamSearch, StreamEndReason, StreamSearchRequest,
    };
    use tokio::sync::mpsc;
    use tokio_stream::wrappers::ReceiverStream;

    let corpus = unit_vectors(8 * CHUNK, DIM, 0xCA11_CE11);
    let mut index = VectorIndex::create(EMBEDDED_TURBOVEC, DIM, BIT_WIDTH).unwrap();
    index.add(&corpus, DIM).unwrap();
    index.prepare().unwrap();
    let (addr, _handle) = start_node(
        index,
        pipestream_search::harness::stated_embedding(pipestream_search::harness::TEST_MODEL, DIM),
    )
    .await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let query = unit_vectors(1, DIM, 0xCA11_0001);

    let (tx, rx) = mpsc::channel(2);
    tx.send(StreamSearchRequest {
        payload: Some(stream_search_request::Payload::Start(StartStreamSearch {
            vector_field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            request_id: "grpc-cancel".to_string(),
            vector: query,
            initial_floor: None,
            floor_token: 0,
            collapse_parents: false,
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let mut inbound = client
        .stream_search(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    tx.send(StreamSearchRequest {
        payload: Some(stream_search_request::Payload::Stop(StopStreamSearch {})),
    })
    .await
    .unwrap();
    drop(tx);

    let mut records = 0u64;
    let summary = loop {
        let message = inbound.message().await.unwrap().expect("terminal summary");
        match message.payload {
            Some(stream_search_response::Payload::Summary(summary)) => break summary,
            Some(stream_search_response::Payload::Batch(batch)) => {
                assert_eq!(batch.hits.len() % STRIDE, 0, "whole records only");
                records += (batch.hits.len() / STRIDE) as u64;
            }
            other => panic!("unexpected stream message: {other:?}"),
        }
    };
    assert_eq!(summary.emitted, records, "{summary:?}");
    assert!(summary.blocks_scanned <= 8, "{summary:?}");
    if summary.status == QueryStatus::Success as i32 {
        assert_eq!(summary.end_reason, StreamEndReason::Exhausted as i32);
        assert_eq!(summary.blocks_scanned, 8, "{summary:?}");
        assert_eq!(summary.emitted, (8 * CHUNK) as u64, "{summary:?}");
    } else {
        assert_eq!(summary.status, QueryStatus::Warn as i32, "{summary:?}");
        assert_eq!(summary.end_reason, StreamEndReason::Abandoned as i32);
    }
}

/// A shard at or above 32,768 rows takes turbovec's bit-planes layout. The
/// streaming scan over one must neither panic (the fork once sized the
/// planes regions for 2-bit codes only) nor lose a row: its emissions,
/// re-sorted, are the exhaustive monolithic top-k bit for bit.
#[test]
fn streaming_a_planes_layout_shard_is_exhaustive() {
    use pipestream_search::vector::{VectorSearchOptions, VectorStreamControl};
    let rows = 40_000;
    let corpus = unit_vectors(rows, DIM, 0x5EED_B1A5);
    let mut index = VectorIndex::create(EMBEDDED_TURBOVEC, DIM, BIT_WIDTH).unwrap();
    index.add(&corpus, DIM).unwrap();
    index.prepare().unwrap();
    for qi in 0..3u64 {
        let query = unit_vectors(1, DIM, 0x57AE_B1A5 + qi);
        let mut emitted: Vec<(u64, u32)> = Vec::new();
        let summary = index
            .try_search_streaming_controlled(
                &query,
                VectorSearchOptions::new(),
                |batch| {
                    emitted.extend(
                        batch
                            .slots
                            .iter()
                            .zip(batch.scores)
                            .map(|(&slot, &score)| (slot as u64, score.to_bits())),
                    );
                    VectorStreamControl::Continue
                },
                || VectorStreamControl::Continue,
            )
            .unwrap();
        assert!(summary.completed, "query {qi}");
        assert_eq!(emitted.len(), rows, "query {qi}: every row emitted");
        emitted.sort_by(|a, b| {
            f32::from_bits(b.1)
                .total_cmp(&f32::from_bits(a.1))
                .then(a.0.cmp(&b.0))
        });
        emitted.truncate(K as usize);
        assert_eq!(
            emitted,
            monolithic_topk(&index, &query, K as usize),
            "query {qi}"
        );
    }
}

#[test]
fn exhaustive_oracle_preserves_signed_scores_and_lower_id_ties() {
    let dim = 64;
    let mut query = vec![0.0; dim];
    query[0] = 1.0;
    let mut corpus = query.clone();
    corpus.extend(query.iter().map(|v| -v));
    corpus.extend_from_slice(&query);
    let mut index = VectorIndex::create(EMBEDDED_TURBOVEC, dim, BIT_WIDTH).unwrap();
    index.add(&corpus, dim).unwrap();
    index.prepare().unwrap();

    let all = index.search_unfiltered(&query, 3);
    let by_id: std::collections::BTreeMap<_, _> = all
        .indices_for_query(0)
        .iter()
        .copied()
        .zip(all.scores_for_query(0).iter().copied())
        .collect();
    assert_eq!(by_id.len(), 3);
    assert!(by_id[&0] > 0.0 && by_id[&1] < 0.0);
    assert_eq!(by_id[&0].to_bits(), by_id[&2].to_bits());
    // The fixture's required order is independent of the oracle's comparator:
    // identical positive rows tie by id, then the opposite vector comes last.
    let expected = [
        (0, by_id[&0].to_bits()),
        (2, by_id[&2].to_bits()),
        (1, by_id[&1].to_bits()),
    ];
    for k in [0, 1, 2, 3, 5] {
        assert_eq!(
            monolithic_topk(&index, &query, k),
            expected[..k.min(expected.len())],
            "k={k} must preserve numeric ranking, ties and score bits"
        );
    }
}
