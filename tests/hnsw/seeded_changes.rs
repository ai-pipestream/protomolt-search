//! A shard whose rows change between the two passes of a `SEEDED_CAP`
//! request, while the same copy answers both. When rows were deleted, replaced
//! or numbered anew, or the copy restarted, the shard's seed rows stay out of
//! the answer. The cap stays while the rows at hand prove it, and otherwise
//! the request runs again without one. Rows that were only appended leave the
//! seed as good as it was.

use super::seeded_cap::{
    append_identified, identified_coordinator, identified_node, identified_vectors, query_vector,
    seeded_request, IDENTIFIED,
};
use super::seeded_pass::{
    check_against_local_only, check_cap, check_whole, documents, local_only, search,
};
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
use dir::{tempdir, TestDir};

/// Rows deleted before any request, so a compaction numbers the rest anew.
const GONE: usize = 9;
/// Rows of an answer deleted between its passes: more than a main pass finds
/// over the cap beside the seed's.
const DELETED: usize = 40;

#[derive(Clone, Copy, Debug)]
enum Change {
    Delete,
    Replace,
    Compact,
    Restart,
    Append,
}

/// How the coordinator reaches the two shards.
#[derive(Clone, Copy, Debug)]
enum Route {
    Unary,
    Streamed,
    RelayedUnary,
    RelayedStreamed,
}

const ROUTES: [Route; 4] = [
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
struct Shards {
    dir: TestDir,
    first: String,
    changing: String,
    faults: Faults,
}

impl Shards {
    async fn serve(tag: &str) -> Self {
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

    async fn coordinator(&self, route: Route) -> CoordinatorServiceImpl {
        let leaves = vec![self.first.clone(), self.changing.clone()];
        let (addrs, streamed) = match route {
            Route::Unary => (leaves, false),
            Route::Streamed => (leaves, true),
            Route::RelayedUnary => (vec![relay(leaves).await], false),
            Route::RelayedStreamed => (vec![relay(leaves).await], true),
        };
        identified_coordinator(addrs).with_stream_search(streamed)
    }

    /// Have `change` happen on shard 1 after its seed answer and before
    /// its main pass. `best` are the ids of its rows in an answer to `query`, best first.
    fn change_between_passes(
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
                Change::Delete => delete(&addr, best[..DELETED].to_vec()).await,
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
    let config = graph_index().backend_config().unwrap();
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

async fn relay(leaves: Vec<String>) -> String {
    // The relay's parent claims the topology; the relay has a map of its own.
    let below = CoordinatorServiceImpl::new(leaves)
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
    pipestream_search::harness::start_relay_over(below).await.0
}

async fn delete(addr: &str, ids: Vec<usize>) {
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
fn of_the_changing_shard(answer: &SearchResponse) -> Vec<usize> {
    let ids = answer.hits.iter().map(|hit| hit.vector_id as usize);
    ids.filter(|id| *id >= IDENTIFIED).collect()
}

/// Run one request with `change` between its passes and check it against one
/// made afterwards. `dropped` is whether its cap has to go, or `None` where
/// the walk over the changed graph may find enough rows to prove it or not.
/// Returns the answer before the change and the one that saw it.
async fn changed(
    route: Route,
    change: Change,
    dropped: Option<bool>,
    q: u64,
) -> (SearchResponse, SearchResponse) {
    let name = format!("{route:?} {change:?}");
    let shards = Shards::serve(&format!("{route:?}_{change:?}")).await;
    let coordinator = shards.coordinator(route).await;
    let query = query_vector(q);
    let ask = seeded_request(&query, Some(false));
    let before = search(&coordinator, ask.clone()).await;
    check_cap(&name, &before, false);
    let best = of_the_changing_shard(&before);
    shards.change_between_passes(route, change, best, query);
    let answer = search(&coordinator, ask.clone()).await;
    assert!(shards.faults.changed(), "{name}: the change never ran");
    check_whole(&name, &answer);
    check_cap(&name, &answer, dropped.unwrap_or(answer.seeded_cap_dropped));
    let local = search(&coordinator, local_only(&ask)).await;
    check_against_local_only(&name, &answer, &local);
    // The next request finds nothing changed.
    let next = search(&coordinator, ask).await;
    check_cap(&name, &next, false);
    check_whole(&name, &next);
    (before, answer)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_deleted_between_the_passes_never_come_back_from_the_seed() {
    for route in ROUTES {
        let (before, after) = changed(route, Change::Delete, Some(true), 31).await;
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
        let (_, after) = changed(route, Change::Replace, Some(false), 32).await;
        let first = &after.hits[0];
        assert_eq!(first.vector_id as usize, 2 * IDENTIFIED, "{route:?}");
        assert_eq!(first.identity.as_ref().unwrap().version, 2, "{route:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_a_compaction_numbers_anew_between_the_passes_are_not_mixed() {
    for route in ROUTES {
        let (before, after) = changed(route, Change::Compact, None, 33).await;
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
        let (before, after) = changed(route, Change::Restart, Some(false), 34).await;
        assert_eq!(before.hits.len(), after.hits.len(), "{route:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_appended_between_the_passes_cause_no_second_run() {
    for route in ROUTES {
        let (_, after) = changed(route, Change::Append, Some(false), 35).await;
        let first = after.hits[0].vector_id as usize;
        assert_eq!(first, 2 * IDENTIFIED, "{route:?}: the new row is the best");
    }
}

/// A relay that goes on without a child names no version, so its parent
/// has nothing to hold the seed's cap and rows against.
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
