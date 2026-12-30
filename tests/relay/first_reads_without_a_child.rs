//! What a relay answers a request's first reads with when a child is away, and
//! what the version it gives then stands for.

use std::time::{Duration, Instant};

use super::*;
use pipestream_search::harness::{seeded_index, stated_embedding, TEST_MODEL};
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::{
    BrowseShardRequest, GetVectorBackendRequest, QueryIssueReason, TermStatsRequest,
    TermStatsResponse,
};
use tonic::transport::Channel;
use tonic::{Code, Status};

struct Relayed {
    relay: NodeServiceClient<Channel>,
    children: Vec<String>,
    faults: [Faults; 2],
}

/// A relay over two shards of four rows each.
async fn relayed() -> Relayed {
    let vectors = unit_vectors(8, DIM, 0x510_0384);
    let (shift, scale) = fit_calibration(DIM, BIT_WIDTH, &vectors);
    let faults = [Faults::default(), Faults::default()];
    let mut children = Vec::new();
    for (shard, rows) in vectors.chunks(4 * DIM).enumerate() {
        let mut index = seeded_index(DIM, BIT_WIDTH, &shift, &scale);
        index.add(rows, DIM).unwrap();
        let config = NodeConfig {
            slot_offset: 4 * shard as u64,
            ..stated_embedding(TEST_MODEL, DIM)
        };
        let node = NodeServiceImpl::new(Some(index), config);
        children.push(serve_faulty(node, faults[shard].clone()).await.0);
    }
    let (relay, ..) = start_relay(children.clone()).await;
    Relayed {
        relay: NodeServiceClient::connect(relay).await.unwrap(),
        children,
        faults,
    }
}

fn versions(partial: bool) -> TermStatsRequest {
    TermStatsRequest {
        version_only: true,
        allow_partial_results: partial,
        ..Default::default()
    }
}

impl Relayed {
    async fn read(&mut self, request: TermStatsRequest) -> Result<TermStatsResponse, Status> {
        let answer = self.relay.term_stats(request).await;
        answer.map(|answer| answer.into_inner())
    }
}

/// The version a relay gives without a child is good for calls that leave the child
/// out, and for no other: the child may be back, with rows nobody counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_version_without_a_child_serves_only_calls_that_leave_it_out() {
    let mut it = relayed().await;
    let whole = it.read(versions(true)).await.unwrap();
    assert!(whole.issues.is_empty());
    assert_eq!(whole.coverage.unwrap().shards_complete, 2);

    it.faults[1].take_down(Code::Unavailable);
    let refused = it.read(versions(false)).await.unwrap_err();
    assert_eq!(refused.code(), Code::Unavailable);
    assert!(refused.message().contains(&it.children[1]), "{refused}");
    let short = it.read(versions(true)).await.unwrap();
    let told: Vec<_> = short
        .issues
        .iter()
        .map(|one| (&one.target, one.reason()))
        .collect();
    assert_eq!(
        told,
        [(&it.children[1], QueryIssueReason::ShardUnavailable)]
    );
    let coverage = short.coverage.unwrap();
    assert_eq!((coverage.shards_complete, coverage.shards_missing), (1, 1));
    assert_ne!(short.stats_epoch, whole.stats_epoch);

    // The child is back.
    it.faults[1].heal();
    let named = vec![it.children[1].clone()];
    let listing = |left_out: Vec<String>| BrowseShardRequest {
        k: 8,
        first_page: true,
        expected_stats_epoch: short.stats_epoch,
        expected_stats_incarnation: short.stats_incarnation.clone(),
        left_out,
        ..Default::default()
    };
    let refused = it.relay.browse_shard(listing(vec![])).await.unwrap_err();
    assert_eq!(refused.code(), Code::Unavailable);
    assert!(refused.message().contains(&it.children[1]), "{refused}");
    let page = it.relay.browse_shard(listing(named.clone())).await;
    let page = page.unwrap().into_inner();
    assert!(page.doc_ids.iter().all(|id| *id < 4), "{:?}", page.doc_ids);
    assert_eq!(page.stats_epoch, short.stats_epoch);

    // Read again without the child, with that version and with none.
    for expected in [short.stats_epoch, 0] {
        let again = TermStatsRequest {
            left_out: named.clone(),
            expected_stats_epoch: expected,
            expected_stats_incarnation: match expected {
                0 => Vec::new(),
                _ => short.stats_incarnation.clone(),
            },
            ..versions(false)
        };
        assert_eq!(it.read(again).await.unwrap().stats_epoch, short.stats_epoch);
    }
    let whole_again = it.read(versions(true)).await.unwrap();
    assert_eq!(whole_again.stats_epoch, whole.stats_epoch);
}

/// A child that stands still is given up in time for the parent to hear of it, also
/// where the relay's own limit is as long as the parent's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_answers_before_its_parent_stops_waiting() {
    let mut it = relayed().await;
    let waits = Duration::from_millis(800);
    it.faults[1].freeze();
    for partial in [false, true] {
        let asked = Instant::now();
        let request = TermStatsRequest {
            caller_timeout_ms: Some(waits.as_millis() as u32),
            ..versions(partial)
        };
        let versions = it.read(request).await;
        assert!(asked.elapsed() < waits, "{:?}", asked.elapsed());
        let asked = Instant::now();
        let request = GetVectorBackendRequest {
            allow_partial_results: partial,
            caller_timeout_ms: Some(waits.as_millis() as u32),
            ..Default::default()
        };
        let backend = it.relay.get_vector_backend(request).await;
        assert!(asked.elapsed() < waits, "{:?}", asked.elapsed());
        if !partial {
            for refused in [versions.unwrap_err(), backend.unwrap_err()] {
                assert_eq!(refused.code(), Code::DeadlineExceeded);
                assert!(refused.message().contains(&it.children[1]), "{refused}");
            }
            continue;
        }
        let backend = backend.unwrap().into_inner();
        assert_eq!((backend.num_vectors, backend.leaf_shards), (4, 2));
        assert_eq!(backend.read_epoch, 0, "it describes no version of all");
        for issues in [versions.unwrap().issues, backend.issues] {
            assert_eq!(issues.len(), 1);
            assert_eq!(issues[0].reason(), QueryIssueReason::ShardTimeout);
            assert_eq!(issues[0].target, it.children[1]);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_without_any_child_left_names_them_all() {
    let mut it = relayed().await;
    it.faults[0].take_down(Code::Unavailable);
    it.faults[1].take_down(Code::ResourceExhausted);
    let refused = it.read(versions(true)).await.unwrap_err();
    assert_eq!(refused.code(), Code::Unavailable);
    for child in &it.children {
        assert!(refused.message().contains(child), "{refused}");
    }
}
