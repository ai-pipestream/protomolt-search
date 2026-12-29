//! NodeService over loopback: a floor that the client sends after the start of a scan
//! must leave the final shard top-k identical to a scan without it, while provably
//! pruning candidates. (`chunked::tests` has one that comes between two chunks.)

mod common;

#[path = "node_loopback/held_scan.rs"]
mod held_scan;
use held_scan::HeldNode;

use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    search_shard_request, search_shard_response, FloorUpdate, SearchShardDone, SearchShardRequest,
    StartShardSearch,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use common::{fit_calibration, unit_vectors, DIM};

const N: usize = 10_000;
const K: u32 = 10;

struct ScanOutcome {
    done: SearchShardDone,
    floor_updates_seen: usize,
}

fn start(query: &[f32]) -> SearchShardRequest {
    SearchShardRequest {
        payload: Some(search_shard_request::Payload::Start(StartShardSearch {
            vector_field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            request_id: "loopback".to_string(),
            k: K,
            vector: query.to_vec(),
            tie_complete: false,
            collapse_parents: false,
            ..Default::default()
        })),
    }
}

/// Start a scan and then send `floor`, which is there when the scan begins.
async fn scan_with_floor(node: &HeldNode, query: &[f32], floor: f32) -> ScanOutcome {
    let floor = search_shard_request::Payload::FloorUpdate(FloorUpdate { floor });
    let floor = SearchShardRequest {
        payload: Some(floor),
    };
    let requests = vec![start(query), floor];
    let scan = drive_scan(&node.addr, requests.clone());
    node.scan_after(&requests, scan).await
}

/// Drive one SearchShard stream manually: send `requests`, then collect
/// responses until Done.
async fn drive_scan(addr: &str, requests: Vec<SearchShardRequest>) -> ScanOutcome {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let (tx, rx) = mpsc::channel::<SearchShardRequest>(8);
    for request in requests {
        tx.send(request).await.unwrap();
    }

    let mut responses = client
        .search_shard(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();

    let mut floor_updates_seen = 0;
    loop {
        match responses.message().await.unwrap() {
            Some(search_shard_response) => match search_shard_response.payload {
                Some(search_shard_response::Payload::FloorUpdate(_)) => {
                    floor_updates_seen += 1;
                }
                Some(search_shard_response::Payload::Done(done)) => {
                    return ScanOutcome {
                        done,
                        floor_updates_seen,
                    };
                }
                Some(search_shard_response::Payload::ReadReady(_)) => {
                    panic!("legacy scan unexpectedly opted into a read context")
                }
                None => panic!("empty response payload"),
            },
            None => panic!("stream closed before Done"),
        }
    }
}

#[test]
fn a_floor_after_the_start_is_lossless() {
    held_scan::runtime().block_on(check_a_lossless_floor());
}

async fn check_a_lossless_floor() {
    let corpus = unit_vectors(N, DIM, 0x10AD_0001);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus[..2_000 * DIM]);
    let mut index = pipestream_search::harness::seeded_index(DIM, 4, &shift, &scale);
    index.add(&corpus, DIM).unwrap();
    index.prepare().unwrap();

    let query = unit_vectors(1, DIM, 0x10AD_0002);
    // The shard's true k-th best is a lossless floor.
    let true_kth = index
        .search_unfiltered(&query, K as usize)
        .scores_for_query(0)[(K - 1) as usize];

    // chunk_blocks=2 → 64 vectors per chunk → ~157 chunks: the floor comes
    // before the scan has found any of its own.
    let node = HeldNode::serve(
        index,
        NodeConfig {
            slot_offset: 0,
            chunk_blocks: 2,
            share_floors: true,
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            ..Default::default()
        },
    )
    .await;

    let baseline = drive_scan(&node.addr, vec![start(&query)]).await;
    let injected = scan_with_floor(&node, &query, true_kth).await;

    let hits_of = |done: &SearchShardDone| {
        done.hits
            .iter()
            .map(|h| (h.vector_id, h.score.to_bits()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        hits_of(&baseline.done),
        hits_of(&injected.done),
        "the floor changed the shard top-k"
    );

    let base_stats = baseline.done.stats.unwrap();
    let inj_stats = injected.done.stats.unwrap();
    assert!(
        inj_stats.candidates_collected < base_stats.candidates_collected,
        "injected floor should prune: {} vs {}",
        inj_stats.candidates_collected,
        base_stats.candidates_collected
    );
    assert!(
        inj_stats.floor_updates_applied > 0,
        "injected floor was never applied to a chunk"
    );
    assert!(
        baseline.floor_updates_seen > 0,
        "node never published its own floor"
    );
}

/// A floor ABOVE the true k-th best is out of contract (lossy by design):
/// the node must not fabricate candidates — hits are the floor-filtered
/// set, possibly fewer than k.
#[test]
fn overhigh_floor_yields_fewer_hits() {
    held_scan::runtime().block_on(check_an_overhigh_floor());
}

async fn check_an_overhigh_floor() {
    let corpus = unit_vectors(4_096, DIM, 0x10AD_0003);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus[..1_024 * DIM]);
    let mut index = pipestream_search::harness::seeded_index(DIM, 4, &shift, &scale);
    index.add(&corpus, DIM).unwrap();

    let query = unit_vectors(1, DIM, 0x10AD_0004);
    let best = index.search_unfiltered(&query, 1).scores_for_query(0)[0];

    let node = HeldNode::serve(
        index,
        NodeConfig {
            slot_offset: 0,
            chunk_blocks: 2,
            share_floors: true,
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            ..Default::default()
        },
    )
    .await;

    let outcome = scan_with_floor(&node, &query, best + 1.0).await;
    assert!(
        outcome.done.hits.is_empty(),
        "floor above every score must yield no hits"
    );
}

/// Sixteen concurrent searches through the coalescing scheduler
/// (scan_parallel=1, so every query after the first must share batches
/// with its neighbors) return exactly the hits a non-coalescing node
/// returns for the same queries — and the batch counters prove
/// multi-query batches actually formed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_coalesced_scans_match_solo() {
    let corpus = unit_vectors(N, DIM, 0x10AD_0007);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus[..2_000 * DIM]);
    let build = || {
        let mut index = pipestream_search::harness::seeded_index(DIM, 4, &shift, &scale);
        index.add(&corpus, DIM).unwrap();
        index.prepare().unwrap();
        index
    };
    let (solo_addr, solo_handle) = common::start_node(
        build(),
        NodeConfig {
            coalesce: false,
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            ..Default::default()
        },
    )
    .await;
    // chunk_blocks=2 keeps each scan slow enough that concurrent arrivals
    // genuinely queue behind the single scan slot.
    let (batched_addr, batched_handle) = common::start_node(
        build(),
        NodeConfig {
            coalesce: true,
            scan_parallel: 1,
            chunk_blocks: 2,
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            ..Default::default()
        },
    )
    .await;

    let queries: Vec<Vec<f32>> = (0..16)
        .map(|i| unit_vectors(1, DIM, 0xC0A1_0000 + i))
        .collect();
    let mut solo = Vec::new();
    for query in &queries {
        solo.push(drive_scan(&solo_addr, vec![start(query)]).await.done);
    }

    let (batches_before, jobs_before) = pipestream_search::node::scan_batch_counters();
    let tasks: Vec<_> = queries
        .iter()
        .map(|query| {
            let addr = batched_addr.clone();
            let query = query.clone();
            tokio::spawn(async move { drive_scan(&addr, vec![start(&query)]).await.done })
        })
        .collect();
    let mut batched = Vec::new();
    for task in tasks {
        batched.push(task.await.unwrap());
    }
    let (batches_after, jobs_after) = pipestream_search::node::scan_batch_counters();

    let hits_of = |done: &SearchShardDone| {
        done.hits
            .iter()
            .map(|h| (h.vector_id, h.score.to_bits()))
            .collect::<Vec<_>>()
    };
    for (i, (s, b)) in solo.iter().zip(&batched).enumerate() {
        assert_eq!(hits_of(s), hits_of(b), "query {i} differs under coalescing");
    }
    let jobs = jobs_after - jobs_before;
    let batches = batches_after - batches_before;
    assert!(
        jobs > batches,
        "no multi-query batch formed ({jobs} jobs in {batches} batches)"
    );

    solo_handle.abort();
    batched_handle.abort();
}
