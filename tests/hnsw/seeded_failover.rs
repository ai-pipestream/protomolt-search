//! A streamed `SEEDED_CAP` search whose seed pass a replica answered. A row
//! id is one copy's own number for the row, and here shard 1's replica
//! numbers its rows in reverse, as a copy compacted on its own might. The
//! seed rows and the scanned rows must come from one copy, or the answer
//! holds a row twice under two ids.

use super::*;
use common::faulty_node::{serve_faulty, Faults};
use pipestream_search::coordinator::{FanoutLimits, RequestFilters};
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::{
    FloorPruneMode, QueryIssueReason, QueryStage, QueryStatus, SearchRequest, SearchResponse,
};
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tonic::Code;

const ROWS: usize = 600;
const K: u32 = 100;

async fn serve(
    vectors: &[f32],
    shard: usize,
) -> (
    String,
    Faults,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
) {
    let mut index = fixtures::graph_index();
    index.add(vectors, fixtures::DIM).unwrap();
    index.prepare().unwrap();
    let config = NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        slot_offset: (shard * ROWS) as u64,
        ..Default::default()
    };
    let faults = Faults::default();
    let node = NodeServiceImpl::new(Some(index), config);
    let (addr, handle) = serve_faulty(node, faults.clone()).await;
    (addr, faults, handle)
}

/// Two graph shards, the second with a replica that holds its rows in
/// reverse, and every row's score for `query` under the primaries' ids.
struct Copies {
    coordinator: CoordinatorServiceImpl,
    primary: Faults,
    replica: Faults,
    query: Vec<f32>,
    scores: HashMap<u64, u32>,
    _handles: Vec<tokio::task::JoinHandle<Result<(), tonic::transport::Error>>>,
}

async fn start() -> Copies {
    start_with(false).await
}

/// [`start`], or with the two copies of shard 1 in each other's place.
async fn start_with(swapped: bool) -> Copies {
    let corpus = unit_vectors(2 * ROWS, fixtures::DIM, 0x05EE_DFA1);
    let (shard_0, shard_1) = corpus.split_at(ROWS * fixtures::DIM);
    let reversed: Vec<f32> = (shard_1.chunks(fixtures::DIM).rev())
        .flatten()
        .copied()
        .collect();
    let (addr_0, _, handle_0) = serve(shard_0, 0).await;
    let (first, second) = if swapped {
        (reversed.as_slice(), shard_1)
    } else {
        (shard_1, reversed.as_slice())
    };
    let (addr_1, primary, handle_1) = serve(first, 1).await;
    let (addr_2, replica, handle_2) = serve(second, 1).await;
    let alone = CoordinatorServiceImpl::new(vec![addr_0, addr_1])
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
    let query = unit_vectors(1, fixtures::DIM, 0x5EED_FA17);
    let unpruned = RequestFilters {
        floor_prune: Some(false),
        ..Default::default()
    };
    let every_row = alone
        .fanout_search("oracle", &query, 2 * ROWS as u32, false, &unpruned)
        .await
        .unwrap();
    Copies {
        coordinator: alone
            .with_replicas(vec![None, Some(addr_2)])
            .with_stream_search(true)
            .with_stream_hnsw(true)
            .with_stream_seed_pass(true)
            .with_allow_partial_results(true),
        primary,
        replica,
        query,
        scores: (every_row.hits.iter())
            .map(|hit| (hit.vector_id, hit.score.to_bits()))
            .collect(),
        _handles: vec![handle_0, handle_1, handle_2],
    }
}

impl Copies {
    /// Race a silent primary's replica after 30 ms. The replica refuses the
    /// seed pass, so the seed is always the primary's.
    fn hedged(mut self) -> Self {
        self.replica.refuse("SearchShard", Code::Unavailable);
        self.coordinator = self.coordinator.with_limits(FanoutLimits {
            hedge_delay: Some(Duration::from_millis(30)),
            ..Default::default()
        });
        self
    }

    async fn seeded(&self) -> SearchResponse {
        self.seeded_top(K).await
    }

    async fn seeded_top(&self, k: u32) -> SearchResponse {
        let request = SearchRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            k,
            vector: self.query.clone(),
            floor_prune: Some(true),
            floor_prune_mode: FloorPruneMode::SeededCap as i32,
            ..Default::default()
        };
        let answer = self.coordinator.search(Request::new(request)).await;
        answer.unwrap().into_inner()
    }

    /// The answer is k rows, none twice, each of shard 1's under the id of
    /// the copy that is to have answered: its score is the one that copy
    /// gives the row of that id.
    fn assert_one_copy(&self, case: &str, answer: &SearchResponse, by_replica: bool) {
        assert_eq!(answer.hits.len(), K as usize, "{case}");
        let rows: HashSet<u64> = (answer.hits.iter())
            .map(|hit| {
                let mut row = hit.vector_id;
                if by_replica && row >= ROWS as u64 {
                    row = 3 * ROWS as u64 - 1 - row;
                }
                assert_eq!(
                    self.scores.get(&row),
                    Some(&hit.score.to_bits()),
                    "{case}: row {}",
                    hit.vector_id
                );
                row
            })
            .collect();
        assert_eq!(rows.len(), K as usize, "{case}: no row twice");
        assert!(
            rows.iter().any(|row| *row >= ROWS as u64),
            "{case}: shard 1 has rows in the answer"
        );
    }
}

fn issues(answer: &SearchResponse) -> Vec<(i32, i32, Option<u32>)> {
    (answer.issues.iter())
        .map(|issue| (issue.reason, issue.stage, issue.shard))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_whose_replica_answered_the_seed_is_scanned_on_that_replica() {
    let copies = start().await;
    let well = copies.seeded().await;
    assert_eq!(well.status, QueryStatus::Success as i32);
    copies.assert_one_copy("both copies well", &well, false);
    assert_eq!(copies.replica.calls("StreamSearch"), 0);

    // The primary refuses the seed only: its stream would answer.
    copies.primary.refuse("SearchShard", Code::Unavailable);
    let scanned = copies.primary.calls("StreamSearch");
    let told = copies.seeded().await;
    assert_eq!(copies.replica.calls("StreamSearch"), 1);
    assert_eq!(copies.primary.calls("StreamSearch"), scanned);
    copies.assert_one_copy("replica answered the seed", &told, true);
    let failover = QueryIssueReason::ReplicaFailover as i32;
    let seed = QueryStage::DenseSeed as i32;
    assert_eq!(issues(&told), vec![(failover, seed, Some(1))]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_answered_the_seed_and_then_fails_leaves_no_seed_row_beside_the_primarys() {
    let copies = start().await;
    copies.primary.refuse("SearchShard", Code::Unavailable);
    copies.replica.refuse("StreamSearch", Code::Unavailable);
    let told = copies.seeded().await;
    assert_eq!(copies.replica.calls("StreamSearch"), 1);
    // Once for the replica that failed, and once more without the seed.
    assert_eq!(copies.primary.calls("StreamSearch"), 2);
    assert!(told.seeded_cap_dropped);
    copies.assert_one_copy("primary scanned", &told, false);
    let failover = QueryIssueReason::ReplicaFailover as i32;
    let seed = QueryStage::DenseSeed as i32;
    assert_eq!(issues(&told), vec![(failover, seed, Some(1))]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_whose_copies_both_fail_after_the_seed_leaves_nothing_of_the_seed() {
    let copies = start().await;
    copies.primary.refuse("SearchShard", Code::Unavailable);
    copies.primary.refuse("StreamSearch", Code::Unavailable);
    copies.replica.refuse("StreamSearch", Code::Unavailable);
    let told = copies.seeded().await;
    assert!(told.seeded_cap_dropped);
    assert_eq!(told.hits.len(), K as usize);
    let left = |id: u64| id < ROWS as u64;
    assert!(told.hits.iter().all(|hit| left(hit.vector_id)));
    assert_eq!(told.status, QueryStatus::Warn as i32);
    let coverage = told.coverage.unwrap();
    assert_eq!((coverage.shards_partial, coverage.shards_missing), (0, 1));
}

/// The replica that wins a race answers with its own rows' version, which is
/// not the one the primary gave the seed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_racing_replica_that_wins_ends_the_seed_its_primary_answered() {
    let copies = start().await.hedged();
    let (primary, replica) = (&copies.primary, &copies.replica);
    primary.slow_start("StreamSearch", Duration::from_secs(5));
    let told = copies.seeded().await;
    // It won once, and the run without the seed asked it first.
    assert_eq!(replica.calls("StreamSearch"), 2);
    assert_eq!(primary.calls("StreamSearch"), 1);
    assert!(told.seeded_cap_dropped);
    copies.assert_one_copy("the replica won", &told, true);
    // The seed was the primary's, and the scan is not.
    let answered = QueryIssueReason::ReplicaAnswered as i32;
    let scan = QueryStage::Dense as i32;
    assert_eq!(issues(&told), vec![(answered, scan, Some(1))]);
    assert_eq!(told.status, QueryStatus::Warn as i32);
}

/// A racing replica that loses changes nothing: the primary's version is the
/// seed's, and the seeded cap stands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_racing_replica_that_loses_leaves_the_seed_standing() {
    let copies = start().await.hedged();
    let (primary, replica) = (&copies.primary, &copies.replica);
    primary.slow_start("StreamSearch", Duration::from_millis(300));
    replica.slow_start("StreamSearch", Duration::from_secs(10));
    let told = copies.seeded().await;
    assert_eq!(replica.calls("StreamSearch"), 1, "the replica raced");
    assert_eq!(primary.calls("StreamSearch"), 1);
    assert!(!told.seeded_cap_dropped);
    copies.assert_one_copy("the primary won", &told, false);
    assert_eq!(
        (told.status, issues(&told)),
        (QueryStatus::Success as i32, Vec::new())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_scanned_on_its_replica_is_not_raced() {
    let mut copies = start().await;
    copies.coordinator = copies.coordinator.with_limits(FanoutLimits {
        hedge_delay: Some(Duration::from_millis(30)),
        ..Default::default()
    });
    copies.primary.refuse("SearchShard", Code::Unavailable);
    copies
        .replica
        .slow_start("StreamSearch", Duration::from_millis(300));
    let told = copies.seeded().await;
    assert_eq!(copies.primary.calls("StreamSearch"), 0);
    assert!(!told.seeded_cap_dropped);
    copies.assert_one_copy("the replica that answered the seed", &told, true);
}

/// A replica that wins the race and then breaks gives the shard back to the
/// primary that answered the seed, and the seed's rows of the shard were
/// dropped when the replica won. The primary's walk under the cap does not
/// find each of them again, so the pass runs again without the seed, and
/// without racing the replica that broke: the answer is the whole one, at
/// every `k` and also for a strict request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_racing_replica_that_wins_and_breaks_gives_the_shard_back_to_the_seeds_primary() {
    let mut copies = start().await.hedged();
    for seed in 0..2 {
        copies.query = unit_vectors(1, fixtures::DIM, 0x5EED_FA17 + seed);
        for k in [10, 50, K] {
            for partial in [true, false] {
                let case = format!("query {seed}, k {k}, partial {partial}");
                copies.coordinator = (copies.coordinator).with_allow_partial_results(partial);
                let scores = |told: &SearchResponse| -> Vec<u32> {
                    told.hits.iter().map(|hit| hit.score.to_bits()).collect()
                };
                let well = copies.seeded_top(k).await;
                assert!(!well.seeded_cap_dropped, "{case}");
                let slow = Duration::from_millis(150);
                copies.primary.slow_start("StreamSearch", slow);
                if partial {
                    copies.replica.fail_after_rows(Code::Unavailable);
                } else {
                    copies.replica.rows_then_fail(Code::Unavailable);
                }
                let asked = copies.replica.calls("StreamSearch");
                let told = copies.seeded_top(k).await;
                let raced = copies.replica.calls("StreamSearch") - asked;
                // A replica whose rows are all under the floor has none to
                // break after, and is asked again without the seed.
                assert!(raced == 1 || partial && raced == 2, "{case}: {raced}");
                copies.primary.heal();
                copies.replica.heal();
                copies.replica.refuse("SearchShard", Code::Unavailable);
                assert_eq!(scores(&told), scores(&well), "{case}");
                assert_eq!(
                    (told.status, issues(&told)),
                    (QueryStatus::Success as i32, Vec::new()),
                    "{case}"
                );
            }
        }
    }
}

/// The same without a seed: the replica's rows raised the floor before it
/// broke, and the primary's walk under that floor may miss some of its own.
/// A search with no race would have waited for the primary and been whole,
/// so this one runs again without the replica.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_racing_replica_that_wins_and_breaks_costs_an_unseeded_search_no_row() {
    let copies = start().await.hedged();
    let ask = |k: u32, vector: Vec<f32>| {
        let request = SearchRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            k,
            vector,
            floor_prune: Some(true),
            ..Default::default()
        };
        let coordinator = copies.coordinator.clone();
        async move {
            let told = coordinator.search(Request::new(request)).await;
            told.unwrap().into_inner()
        }
    };
    let scores = |told: &SearchResponse| -> Vec<u32> {
        told.hits.iter().map(|hit| hit.score.to_bits()).collect()
    };
    for query in unit_vectors(12, fixtures::DIM, 0x5EED_FA17).chunks(fixtures::DIM) {
        for k in [10, 50] {
            let well = ask(k, query.to_vec()).await;
            let slow = Duration::from_millis(50);
            copies.primary.slow_start("StreamSearch", slow);
            copies.replica.rows_then_fail(Code::Unavailable);
            let told = ask(k, query.to_vec()).await;
            copies.primary.heal();
            copies.replica.heal();
            copies.replica.refuse("SearchShard", Code::Unavailable);
            assert_eq!(scores(&told), scores(&well), "k {k}");
            assert_eq!(
                (told.status, issues(&told)),
                (QueryStatus::Success as i32, Vec::new()),
                "k {k}"
            );
        }
    }
}

/// Without a race: shard 1's primary sends its rows and breaks at its
/// summary, and the replica's walk under the floor they raised may miss some
/// of its own. The pass runs again with the replica asked first, so the
/// answer is the one the replica gives when the primary sends nothing at all,
/// also for a request that refuses a partial one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_primary_that_breaks_at_its_summary_costs_an_unseeded_search_no_row() {
    // The graph of the rows in their own order is the one that misses some.
    let copies = start_with(true).await;
    let ask = |k: u32, vector: Vec<f32>, strict: bool| {
        let request = SearchRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            k,
            vector,
            floor_prune: Some(true),
            allow_partial_results: Some(!strict),
            ..Default::default()
        };
        let coordinator = copies.coordinator.clone();
        async move {
            let told = coordinator.search(Request::new(request)).await;
            told.unwrap().into_inner()
        }
    };
    let scores = |told: &SearchResponse| -> Vec<u32> {
        told.hits.iter().map(|hit| hit.score.to_bits()).collect()
    };
    let failover = QueryIssueReason::ReplicaFailover as i32;
    for query in unit_vectors(24, fixtures::DIM, 0x5EED_FA17).chunks(fixtures::DIM) {
        for (k, strict) in [(10, false), (50, true)] {
            copies.primary.refuse("StreamSearch", Code::Unavailable);
            let well = ask(k, query.to_vec(), strict).await;
            copies.primary.heal();
            copies.primary.rows_then_fail(Code::Unavailable);
            let told = ask(k, query.to_vec(), strict).await;
            copies.primary.heal();
            assert_eq!(scores(&told), scores(&well), "k {k}");
            assert_eq!(told.status, QueryStatus::Warn as i32, "k {k}");
            let reasons = issues(&told)
                .iter()
                .map(|issue| issue.0)
                .collect::<Vec<_>>();
            assert_eq!(reasons, [failover], "k {k}");
        }
    }
}
