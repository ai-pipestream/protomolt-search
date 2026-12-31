//! A shard whose rows change between the two passes of a `SEEDED_CAP`
//! request, while the same copy answers both. Rows that were deleted or
//! replaced stay out of the answer, and the rest of the seed holds: the cap
//! is proven by the rows that are left, or lowered to them. Rows that were
//! numbered anew, or a copy that restarted, end the seed: the answer is the
//! one a request made after the change gets with no cap. Rows that were only
//! appended leave the seed as good as it was.

use super::seeded_cap::{
    append_identified, identified_coordinator, identified_node, identified_vectors, query_vector,
    seeded_request, IDENTIFIED,
};
use super::seeded_pass::{check_cap, check_whole, documents, local_only, search};
use super::*;
use common::faulty_node::{serve_faulty, Faults};
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::{
    CommitReplacementsRequest, CompactShardRequest, ConfigureVectorBackendRequest,
    DeleteDocumentsRequest, QueryStatus, Replacement, SearchResponse, VectorBackendConfig,
};
use std::path::Path;

#[path = "../common/dir.rs"]
pub(super) mod dir;
#[path = "seeded_first_depth.rs"]
mod first_depth;
use dir::{tempdir, TestDir};

/// Rows deleted before any request, so a compaction numbers the rest anew.
const GONE: usize = 9;
/// Rows of an answer deleted between its passes: more than a main pass finds
/// over the cap beside the seed's, so the cap has to be lowered.
const DELETED: usize = 40;

#[derive(Clone, Copy, Debug)]
pub(super) enum Change {
    Delete,
    Replace,
    Compact,
    Restart,
    Append,
}

/// How the coordinator reaches the two shards.
#[derive(Clone, Copy, Debug)]
pub(super) enum Route {
    Unary,
    Streamed,
    RelayedUnary,
    RelayedStreamed,
}

pub(super) const ROUTES: [Route; 4] = [
    Route::Unary,
    Route::Streamed,
    Route::RelayedUnary,
    Route::RelayedStreamed,
];

pub(super) fn config(dir: &Path) -> NodeConfig {
    NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        slot_offset: IDENTIFIED as u64,
        index_path: Some(dir.join("shard.tv")),
        vector_backend: HNSW.to_string(),
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        wal: true,
        wal_buckets: 4,
        ..Default::default()
    }
}

/// Shard 0, which never changes, and shard 1 on disk.
pub(super) struct Shards {
    dir: TestDir,
    first: String,
    changing: String,
    pub(super) faults: Faults,
}

impl Shards {
    pub(super) async fn serve(tag: &str) -> Self {
        let dir = tempdir(tag);
        let first: Vec<usize> = (0..IDENTIFIED).collect();
        let second: Vec<usize> = (IDENTIFIED..2 * IDENTIFIED).collect();
        let faults = Faults::default();
        let node = NodeServiceImpl::open(config(&dir), None).unwrap();
        let (changing, _) = serve_faulty(node, faults.clone()).await;
        configure(&changing).await;
        append_identified(&changing, &second, 1, identified_vectors(&second)).await;
        delete(&changing, (IDENTIFIED..IDENTIFIED + GONE).collect()).await;
        let mut client = NodeServiceClient::connect(changing.clone()).await.unwrap();
        client.flush(FlushRequest {}).await.unwrap();
        Self {
            first: identified_node(&first, 0, Faults::default()).await,
            dir,
            changing,
            faults,
        }
    }

    pub(super) async fn coordinator(&self, route: Route) -> CoordinatorServiceImpl {
        let leaves = vec![self.first.clone(), self.changing.clone()];
        let (addrs, streamed) = match route {
            Route::Unary => (leaves, false),
            Route::Streamed => (leaves, true),
            Route::RelayedUnary => (vec![relay(leaves).await], false),
            Route::RelayedStreamed => (vec![relay(leaves).await], true),
        };
        identified_coordinator(addrs)
            .with_stream_search(streamed)
            .with_stream_hnsw(true)
    }

    /// Have `change` happen on shard 1 after its seed answer and before
    /// its main pass: to the rows `best`, of which there is at least one, or
    /// a new row holding `query`.
    pub(super) fn change_between_passes(
        &self,
        route: Route,
        change: Change,
        best: Vec<usize>,
        query: Vec<f32>,
    ) {
        let (addr, faults) = (self.changing.clone(), self.faults.clone());
        let config = config(&self.dir);
        let work = async move {
            match change {
                Change::Delete => delete(&addr, best).await,
                Change::Replace => replace(&addr, best[0], query).await,
                Change::Compact => {
                    let mut client = NodeServiceClient::connect(addr).await.unwrap();
                    let compacted = client.compact_shard(CompactShardRequest::default());
                    let compacted = compacted.await.unwrap().into_inner();
                    assert_eq!(compacted.tombstones_reclaimed as usize, GONE);
                }
                Change::Restart => {
                    faults.restart_as(NodeServiceImpl::open(config, None).unwrap());
                }
                Change::Append => append_identified(&addr, &[2 * IDENTIFIED], 1, query).await,
            }
        };
        match route {
            Route::Unary | Route::RelayedUnary => self.faults.change_after("SearchShard", 1, work),
            Route::Streamed | Route::RelayedStreamed => {
                self.faults.change_after("StreamSearch", 0, work)
            }
        }
    }
}

/// State the shard's graph provider before its first row, so that its log
/// can be compacted.
pub(super) async fn configure(addr: &str) {
    configure_as(addr, &fixtures::sparse_graph_index()).await;
}

/// [`configure`] with the provider of `like`.
pub(super) async fn configure_as(addr: &str, like: &VectorIndex) {
    let config = like.backend_config().unwrap();
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    client
        .configure_vector_backend(ConfigureVectorBackendRequest {
            dim: DIM as u32,
            config: Some(VectorBackendConfig {
                backend_kind: config.backend_kind,
                config_format: config.config_format,
                payload: config.payload,
            }),
        })
        .await
        .unwrap();
}

pub(super) async fn relay(leaves: Vec<String>) -> String {
    // The relay's parent claims the topology; the relay has a map of its own.
    let below = CoordinatorServiceImpl::new(leaves)
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
    pipestream_search::harness::start_relay_over(below).await.0
}

pub(super) async fn delete(addr: &str, ids: Vec<usize>) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let doc_ids: Vec<u64> = ids.iter().map(|&id| id as u64).collect();
    let deleted = client.delete_documents(DeleteDocumentsRequest {
        doc_ids,
        ..Default::default()
    });
    assert_eq!(
        deleted.await.unwrap().into_inner().deleted as usize,
        ids.len()
    );
}

/// Put version 2 of the document of row `old`, holding `vector`, in its place.
async fn replace(addr: &str, old: usize, vector: Vec<f32>) {
    append_identified(addr, &[old], 2, vector).await;
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let replacement = Replacement {
        old_doc_id: old as u64,
        new_doc_id: 2 * IDENTIFIED as u64,
    };
    client
        .commit_replacements(CommitReplacementsRequest {
            replacements: vec![replacement],
            ..Default::default()
        })
        .await
        .unwrap();
}

/// The ids of the rows of an answer that are shard 1's, best first.
pub(super) fn of_the_changing_shard(answer: &SearchResponse) -> Vec<usize> {
    let ids = answer.hits.iter().map(|hit| hit.vector_id as usize);
    ids.filter(|id| *id >= IDENTIFIED).collect()
}

/// How the main pass of a request came to its answer.
#[derive(Debug, PartialEq)]
enum Ran {
    /// Once, under the seed's cap.
    Once,
    /// Again under a cap measured on the rows that are left.
    Lowered,
    /// Again without a cap.
    Dropped,
}

/// Run one request with `change` between its passes, and check it against
/// one made afterwards: the same rows when its cap was dropped, and under a
/// cap all but the one in a hundred a pruned graph walk may miss. Returns
/// the answer before the change, the one that saw it, and how it ran.
async fn changed(route: Route, change: Change, q: u64) -> (SearchResponse, SearchResponse, Ran) {
    let name = format!("{route:?} {change:?}");
    let shards = Shards::serve(&format!("{route:?}_{change:?}")).await;
    let coordinator = shards.coordinator(route).await;
    let query = query_vector(q);
    let ask = seeded_request(&query, Some(false));
    let rpc = match route {
        Route::Unary | Route::RelayedUnary => "SearchShard",
        Route::Streamed | Route::RelayedStreamed => "StreamSearch",
    };
    let before = search(&coordinator, ask.clone()).await;
    check_cap(&name, &before, false);
    let undisturbed = shards.faults.calls(rpc);
    let mut best = of_the_changing_shard(&before);
    best.truncate(DELETED);
    shards.change_between_passes(route, change, best, query);
    let answer = search(&coordinator, ask.clone()).await;
    assert!(shards.faults.changed(), "{name}: the change never ran");
    let ran = match shards.faults.calls(rpc) - undisturbed {
        _ if answer.seeded_cap_dropped => Ran::Dropped,
        calls if calls == undisturbed => Ran::Once,
        calls if calls == undisturbed + 1 => Ran::Lowered,
        calls => panic!("{name}: {calls} calls"),
    };
    assert_eq!(answer.seeded_cap_lowered, ran == Ran::Lowered, "{name}");
    check_whole(&name, &answer);
    check_cap(&name, &answer, ran == Ran::Dropped);
    let local = search(&coordinator, local_only(&ask)).await;
    let (found, want) = (documents(&answer.hits), documents(&local.hits));
    if ran == Ran::Dropped {
        assert_eq!(found, want, "{name}");
    }
    let missed = want.iter().filter(|row| !found.contains(row)).count();
    assert!(missed <= want.len() / 100, "{name}: missed {missed}");
    // The next request finds nothing changed.
    let next = search(&coordinator, ask).await;
    check_cap(&name, &next, false);
    check_whole(&name, &next);
    (before, answer, ran)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_deleted_between_the_passes_never_come_back_from_the_seed() {
    for route in ROUTES {
        let (before, after, ran) = changed(route, Change::Delete, 31).await;
        assert_eq!(ran, Ran::Lowered, "{route:?}");
        let gone = documents(&before.hits);
        let gone = gone.iter().filter(|(key, _)| key.as_str() >= "doc-001200");
        let left = documents(&after.hits);
        for row in gone.take(DELETED) {
            assert!(!left.contains(row), "{route:?}: {row:?} was deleted");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_document_replaced_between_the_passes_is_answered_once_as_it_is_now() {
    for route in ROUTES {
        let (_, after, ran) = changed(route, Change::Replace, 32).await;
        assert_eq!(
            ran,
            Ran::Once,
            "{route:?}: the new row makes up for the old"
        );
        let first = &after.hits[0];
        assert_eq!(first.vector_id as usize, 2 * IDENTIFIED, "{route:?}");
        assert_eq!(first.identity.as_ref().unwrap().version, 2, "{route:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_a_compaction_numbers_anew_between_the_passes_are_not_mixed() {
    for route in ROUTES {
        let (before, after, ran) = changed(route, Change::Compact, 33).await;
        assert_eq!(ran, Ran::Dropped, "{route:?}");
        let ids = |answer: &SearchResponse| of_the_changing_shard(answer);
        assert_ne!(
            ids(&before),
            ids(&after),
            "{route:?}: nothing was renumbered"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_that_restarts_between_the_passes_ends_the_seed() {
    for route in ROUTES {
        let (before, after, ran) = changed(route, Change::Restart, 34).await;
        assert_eq!(ran, Ran::Dropped, "{route:?}");
        assert_eq!(before.hits.len(), after.hits.len(), "{route:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_appended_between_the_passes_cause_no_second_run() {
    for route in ROUTES {
        let (_, after, ran) = changed(route, Change::Append, 35).await;
        assert_eq!(ran, Ran::Once, "{route:?}");
        let first = after.hits[0].vector_id as usize;
        assert_eq!(first, 2 * IDENTIFIED, "{route:?}: the new row is the best");
    }
}

/// A relay that lost a child since the seed does not account for its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_that_loses_a_child_between_the_passes_ends_the_seed() {
    for (route, rpc, answered) in [
        (Route::RelayedUnary, "SearchShard", 1),
        (Route::RelayedStreamed, "StreamSearch", 0),
    ] {
        let shards = Shards::serve(&format!("lost_{route:?}")).await;
        let coordinator = shards.coordinator(route).await;
        let left = identified_coordinator(vec![shards.first.clone()]);
        let ask = seeded_request(&query_vector(36), Some(true));
        let want = search(&left, local_only(&ask)).await;
        let faults = &shards.faults;
        faults.refuse_after(rpc, answered, tonic::Code::Unavailable);
        let answer = search(&coordinator, ask).await;
        check_whole(rpc, &answer);
        check_cap(rpc, &answer, true);
        assert_eq!(answer.status, QueryStatus::Warn as i32, "{rpc}");
        assert_eq!(documents(&answer.hits), documents(&want.hits), "{rpc}");
    }
}

/// A relay whose child is away in both passes answers both for the same
/// children, and the seed holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_whose_child_stays_away_keeps_the_seed() {
    for route in [Route::RelayedUnary, Route::RelayedStreamed] {
        let shards = Shards::serve(&format!("away_{route:?}")).await;
        let coordinator = shards.coordinator(route).await;
        let left = identified_coordinator(vec![shards.first.clone()]);
        let ask = seeded_request(&query_vector(37), Some(true));
        let want = search(&left, ask.clone()).await;
        for rpc in ["SearchShard", "StreamSearch"] {
            shards.faults.refuse_after(rpc, 0, tonic::Code::Unavailable);
        }
        let answer = search(&coordinator, ask).await;
        check_cap(&format!("{route:?}"), &answer, false);
        assert_eq!(answer.status, QueryStatus::Warn as i32, "{route:?}");
        assert_eq!(documents(&answer.hits), documents(&want.hits), "{route:?}");
    }
}
