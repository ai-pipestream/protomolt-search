//! `SEEDED_CAP`: the seed pass's cap prunes every shard's walk, the answer
//! does not depend on which shard is slow, it holds every row the cap was
//! measured from, a shard lost during the seed is reported under the seed
//! stage, and the combinations a cap cannot serve are refused.

use super::*;
use common::faulty_node::{serve_faulty, Faults};
use pipestream_search::coordinator::{FanoutResult, RequestFilters};
use pipestream_search::harness::TEST_MODEL;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::{FloorPruneMode, QueryStage, QueryStatus, ScoredHit, SearchRequest};
use std::collections::HashSet;
use std::time::Duration;
use tonic::Code;

const N_SHARDS: usize = 4;
const ROWS: usize = 3_000;
pub(super) const K: u32 = 200;
/// The seed depth of four equal shards at `K`: `ceil(50 + 16 sqrt(37.5))`.
const SEED_DEPTH: u32 = 148;

fn shard_index(mut index: VectorIndex, corpus: &[f32], shard: usize) -> VectorIndex {
    let dim = fixtures::DIM;
    index
        .add(&corpus[shard * ROWS * dim..(shard + 1) * ROWS * dim], dim)
        .unwrap();
    index.prepare().unwrap();
    index
}

fn at(shard: usize) -> NodeConfig {
    NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        slot_offset: (shard * ROWS) as u64,
        ..Default::default()
    }
}

/// Four graph shards; shard 1 answers through `faults`.
pub(super) async fn fleet(
    faults: &Faults,
) -> (
    Vec<String>,
    Vec<tokio::task::JoinHandle<Result<(), tonic::transport::Error>>>,
) {
    fleet_of(&fleet_corpus(), fixtures::fixed_graph_index, faults).await
}

/// The rows of [`fleet`] in graphs so sparse that pruned walks miss some.
pub(super) async fn sparse_fleet(
    faults: &Faults,
) -> (
    Vec<String>,
    Vec<tokio::task::JoinHandle<Result<(), tonic::transport::Error>>>,
) {
    fleet_of(&fleet_corpus(), fixtures::sparse_graph_index, faults).await
}

fn fleet_corpus() -> Vec<f32> {
    unit_vectors(N_SHARDS * ROWS, fixtures::DIM, 0x05EE_DCA9)
}

/// Four shards over `corpus`, each a graph that `empty` starts; shard 1
/// answers through `faults`.
async fn fleet_of(
    corpus: &[f32],
    empty: fn() -> VectorIndex,
    faults: &Faults,
) -> (
    Vec<String>,
    Vec<tokio::task::JoinHandle<Result<(), tonic::transport::Error>>>,
) {
    let mut addrs = Vec::new();
    let mut handles = Vec::new();
    for shard in 0..N_SHARDS {
        let index = shard_index(empty(), corpus, shard);
        let (addr, handle) = if shard == 1 {
            let node = NodeServiceImpl::new(Some(index), at(shard));
            serve_faulty(node, faults.clone()).await
        } else {
            start_node(index, at(shard)).await
        };
        addrs.push(addr);
        handles.push(handle);
    }
    (addrs, handles)
}

pub(super) fn coordinator(addrs: &[String]) -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::new(addrs.to_vec()).with_vector_field("vector", TEST_MODEL)
}

pub(super) fn seeded() -> RequestFilters {
    RequestFilters {
        floor_prune: Some(true),
        floor_k: Some(K),
        floor_prune_mode: FloorPruneMode::SeededCap,
        ..Default::default()
    }
}

/// Row ids and score bits, in answer order.
type Rows = Vec<(u64, u32)>;

fn rows(hits: &[ScoredHit]) -> Rows {
    hits.iter()
        .map(|hit| (hit.vector_id, hit.score.to_bits()))
        .collect()
}

pub(super) fn query_vector(q: u64) -> Vec<f32> {
    unit_vectors(1, fixtures::DIM, 0x5EED_F000 + q)
}

/// The best `K` rows of every shard's unpruned walk at the seed depth:
/// the rows the cap is measured from.
async fn seed_rows(coordinator: &CoordinatorServiceImpl, q: &[f32]) -> Vec<(u64, f32)> {
    let unpruned = RequestFilters {
        floor_prune: Some(false),
        ..Default::default()
    };
    let seed = coordinator
        .fanout_search("seed-oracle", q, SEED_DEPTH, false, &unpruned)
        .await
        .unwrap();
    let mut all: Vec<(u64, f32)> = seed
        .shard_hits
        .into_iter()
        .flat_map(|(_, rows)| rows)
        .collect();
    all.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    all.truncate(K as usize);
    all
}

/// Timings that change which shard answers first and when its rows and
/// floors arrive.
pub(super) fn timings() -> Vec<(&'static str, Option<(bool, Duration)>)> {
    vec![
        ("no slow shard", None),
        (
            "slow before its walk, 40 ms",
            Some((true, Duration::from_millis(40))),
        ),
        (
            "slow before its walk, 3 ms",
            Some((true, Duration::from_millis(3))),
        ),
        (
            "slow answer, 40 ms",
            Some((false, Duration::from_millis(40))),
        ),
    ]
}

pub(super) fn apply(faults: &Faults, timing: Option<(bool, Duration)>) {
    faults.heal();
    for rpc in ["SearchShard", "StreamSearch"] {
        match timing {
            Some((true, delay)) => faults.slow_start(rpc, delay),
            Some((false, delay)) => faults.slow_answer(rpc, delay),
            None => {}
        }
    }
}

fn floor_pruned_walks(result: &FanoutResult) -> u32 {
    result
        .shard_stats
        .iter()
        .flatten()
        .map(|stats| stats.floor_pruned)
        .sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seeded_cap_answer_holds_its_seed_rows_and_does_not_depend_on_timing() {
    let faults = Faults::default();
    let (addrs, _handles) = fleet(&faults).await;
    let unary = coordinator(&addrs).with_stream_search(false);
    let streamed = coordinator(&addrs)
        .with_stream_search(true)
        .with_stream_hnsw(true);
    let mut pruned = 0;
    for q in 0..4 {
        let query = query_vector(q);
        let seed = seed_rows(&unary, &query).await;
        assert_eq!(seed.len(), K as usize, "the seed proves a cap");
        let kth = seed.last().unwrap().1;
        let mut first: Option<(Rows, Rows)> = None;
        for (name, timing) in timings() {
            apply(&faults, timing);
            let one = unary
                .fanout_search("seeded", &query, K, false, &seeded())
                .await
                .unwrap();
            let stream = streamed
                .fanout_stream_search("seeded-stream", &query, K, None, &seeded())
                .await
                .unwrap();
            for (route, hits) in [("unary", &one.hits), ("stream", &stream.hits)] {
                assert_eq!(hits.len(), K as usize, "q{q} {name} {route}");
                let held: HashSet<u64> = hits.iter().map(|hit| hit.vector_id).collect();
                assert!(
                    seed.iter().all(|(id, _)| held.contains(id)),
                    "q{q} {name} {route}: every seed row stays in the answer"
                );
                assert!(hits.last().unwrap().score >= kth, "q{q} {name} {route}");
            }
            pruned += floor_pruned_walks(&one);
            let answers = (rows(&one.hits), rows(&stream.hits));
            match &first {
                None => first = Some(answers),
                Some(first) => assert_eq!(&answers, first, "q{q} {name}"),
            }
        }
    }
    faults.heal();
    assert!(pruned > 0, "the cap prunes some shard's walk");
}

pub(super) fn seeded_request(q: &[f32], allow_partial_results: Option<bool>) -> SearchRequest {
    SearchRequest {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        k: K,
        vector: q.to_vec(),
        floor_prune: Some(true),
        floor_prune_mode: FloorPruneMode::SeededCap as i32,
        allow_partial_results,
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_lost_during_the_seed_is_reported_under_the_seed_stage() {
    let faults = Faults::default();
    let (addrs, _handles) = fleet(&faults).await;
    let coordinator = coordinator(&addrs);
    let query = query_vector(9);
    faults.refuse("SearchShard", Code::Unavailable);
    let answer = coordinator
        .search(Request::new(seeded_request(&query, Some(true))))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(answer.status, QueryStatus::Warn as i32);
    assert_eq!(answer.issues.len(), 1, "{:?}", answer.issues);
    let issue = &answer.issues[0];
    assert_eq!(issue.stage, QueryStage::DenseSeed as i32);
    assert_eq!(issue.shard, Some(1));
    assert_eq!(answer.hits.len(), K as usize);
    let lost = (ROWS as u64)..(2 * ROWS as u64);
    assert!(answer.hits.iter().all(|hit| !lost.contains(&hit.vector_id)));

    let strict = coordinator
        .search(Request::new(seeded_request(&query, Some(false))))
        .await;
    let refused = strict.expect_err("a request that refuses a partial answer fails");
    assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
    faults.heal();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_combinations_a_seeded_cap_cannot_serve_are_refused() {
    let faults = Faults::default();
    let (addrs, _handles) = fleet(&faults).await;
    let coordinator = coordinator(&addrs);
    let query = query_vector(11);
    let refused = |request: SearchRequest| {
        let coordinator = &coordinator;
        async move {
            let answer = coordinator.search(Request::new(request)).await;
            answer.expect_err("refused").code()
        }
    };
    let base = seeded_request(&query, None);
    let cases = [
        (
            "no floor pruning",
            SearchRequest {
                floor_prune: None,
                ..base.clone()
            },
        ),
        (
            "floor pruning off",
            SearchRequest {
                floor_prune: Some(false),
                ..base.clone()
            },
        ),
        (
            "parents",
            SearchRequest {
                collapse_parents: true,
                ..base.clone()
            },
        ),
        (
            "unknown mode",
            SearchRequest {
                floor_prune_mode: 99,
                ..base.clone()
            },
        ),
        (
            "a seed shallower than its gate",
            SearchRequest {
                seed_depth_percent: Some(99),
                ..base.clone()
            },
        ),
        (
            "a seed depth without a seed",
            SearchRequest {
                floor_prune_mode: FloorPruneMode::LocalOnly as i32,
                seed_depth_percent: Some(200),
                ..base.clone()
            },
        ),
    ];
    for (name, request) in cases {
        assert_eq!(refused(request).await, Code::InvalidArgument, "{name}");
    }
    let served = coordinator
        .search(Request::new(base))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(served.hits.len(), K as usize);
    assert_eq!(served.status, QueryStatus::Success as i32);
}

/// Rows of each shard whose rows carry document identities.
pub(super) const IDENTIFIED: usize = 1_200;

/// The vectors of `rows` of the identified corpus.
pub(super) fn identified_vectors(rows: &[usize]) -> Vec<f32> {
    let dim = fixtures::DIM;
    let corpus = unit_vectors(IDENTIFIED * 2, dim, 0x05EE_D1D0);
    let vectors = rows
        .iter()
        .flat_map(|gid| &corpus[gid * dim..(gid + 1) * dim]);
    vectors.copied().collect()
}

/// Append the documents `doc-{gid}` of `rows`, at `version`, with `vectors`.
pub(super) async fn append_identified(addr: &str, rows: &[usize], version: u64, vectors: Vec<f32>) {
    use pipestream_search::pb::DocumentIdentity;
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let docs = rows.iter().map(|gid| {
        let text = format!("seeded doc {gid}");
        AddDocumentsRequest {
            text: text.clone(),
            analysis: Some(body_spec()),
            original_source: Some(common::protobuf_source(&text, "src")),
            identity: Some(DocumentIdentity {
                document_key: format!("doc-{gid:06}").into_bytes(),
                version,
                chunk_ordinal: None,
            }),
            ..Default::default()
        }
    });
    let docs: Vec<AddDocumentsRequest> = docs.collect();
    client
        .add_documents(tokio_stream::iter(docs))
        .await
        .unwrap();
    let vectors = AddVectorsRequest::vectors_only(vectors, fixtures::DIM as u32, TEST_MODEL);
    pipestream_search::harness::add_vectors(&client, tokio_stream::iter([vectors]))
        .await
        .unwrap();
}

/// A node holding `rows` of the identified corpus, in that order, from row
/// id `slot_offset`; row `gid` is the document `doc-{gid}`. Its calls go
/// through `faults`.
pub(super) async fn identified_node(rows: &[usize], slot_offset: usize, faults: Faults) -> String {
    let node = NodeServiceImpl::new(
        Some(fixtures::sparse_graph_index()),
        NodeConfig {
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            slot_offset: slot_offset as u64,
            analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            ..Default::default()
        },
    );
    let (addr, _) = serve_faulty(node, faults).await;
    append_identified(&addr, rows, 1, identified_vectors(rows)).await;
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    addr
}

/// A coordinator over identified shards that resolves their rows.
pub(super) fn identified_coordinator(addrs: Vec<String>) -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::new(addrs)
        .with_bm25(
            Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            Default::default(),
        )
        .with_topology_generation(fixtures::GENERATION)
        .with_vector_field("vector", TEST_MODEL)
}

/// Two graph shards whose rows carry document identities, behind a
/// coordinator that resolves them.
pub(super) async fn identity_fleet() -> CoordinatorServiceImpl {
    let mut addrs = Vec::new();
    for shard in 0..2 {
        let rows: Vec<usize> = (shard * IDENTIFIED..(shard + 1) * IDENTIFIED).collect();
        addrs.push(identified_node(&rows, rows[0], Faults::default()).await);
    }
    identified_coordinator(addrs)
}

/// Every row's identity, by row id.
fn identities(hits: &[ScoredHit]) -> std::collections::BTreeMap<u64, Vec<u8>> {
    hits.iter()
        .map(|hit| {
            let key = hit.identity.as_ref().map(|id| id.document_key.clone());
            (hit.vector_id, key.unwrap_or_default())
        })
        .collect()
}

/// A seed row enters the streamed collector before any stream sends it,
/// so it must arrive with the identity the stream would have given it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seeded_rows_keep_the_identities_a_local_only_answer_carries() {
    let unary = identity_fleet().await.with_stream_search(false);
    let streamed = unary
        .clone()
        .with_stream_search(true)
        .with_stream_hnsw(true);
    let query = query_vector(21);
    let local = RequestFilters {
        floor_prune: Some(true),
        floor_k: Some(K),
        ..Default::default()
    };
    let baseline = streamed
        .fanout_stream_search("local-ids", &query, K, None, &local)
        .await
        .unwrap();
    let expected = identities(&baseline.hits);
    assert_eq!(expected.len(), K as usize);
    assert!(
        expected.values().all(|key| key.starts_with(b"doc-")),
        "a LOCAL_ONLY stream resolves every row's identity"
    );
    let stream = streamed
        .fanout_stream_search("seeded-ids", &query, K, None, &seeded())
        .await
        .unwrap();
    let one = unary
        .fanout_search("seeded-ids-unary", &query, K, false, &seeded())
        .await
        .unwrap();
    for (route, hits) in [("stream", &stream.hits), ("unary", &one.hits)] {
        for (id, key) in identities(hits) {
            let want = format!("doc-{id:06}").into_bytes();
            assert_eq!(key, want, "{route}: row {id}");
        }
    }
}

/// The cap an independent seed proves: each shard asked alone, so no shard
/// can see another's scores, for its best `SEED_DEPTH` rows unpruned; just
/// under the `K`-th best of their merge.
async fn independent_cap(addrs: &[String], q: &[f32]) -> f32 {
    let unpruned = RequestFilters {
        floor_prune: Some(false),
        ..Default::default()
    };
    let mut all: Vec<f32> = Vec::new();
    for addr in addrs {
        let alone = coordinator(std::slice::from_ref(addr));
        let seed = alone
            .fanout_search("seed-alone", q, SEED_DEPTH, false, &unpruned)
            .await
            .unwrap();
        assert_eq!(seed.hits.len(), SEED_DEPTH as usize);
        all.extend(seed.hits.iter().map(|hit| hit.score));
    }
    all.sort_by(|a, b| b.total_cmp(a));
    all[K as usize - 1].next_down()
}

/// A fleet whose shard 0 holds only rows close to `query`, so its
/// `SEED_DEPTH`-th best beats the `K`-th best of the merged seed: a floor
/// it published would cut rows the cap is measured from out of a slower
/// shard's answer.
async fn skewed_fleet(
    faults: &Faults,
    query: &[f32],
) -> (
    Vec<String>,
    Vec<tokio::task::JoinHandle<Result<(), tonic::transport::Error>>>,
) {
    let dim = fixtures::DIM;
    let mut corpus = unit_vectors(N_SHARDS * ROWS, dim, 0x05EE_5CE0);
    for row in corpus[..ROWS * dim].chunks_exact_mut(dim) {
        for (x, q) in row.iter_mut().zip(query) {
            *x = 0.25 * *x + q;
        }
        let norm = row.iter().map(|x| x * x).sum::<f32>().sqrt();
        row.iter_mut().for_each(|x| *x /= norm);
    }
    fleet_of(&corpus, fixtures::fixed_graph_index, faults).await
}

/// The seed pass shares no score between its shards, so the cap is the
/// same whichever shard answers first or how late, and it is the cap of
/// shards asked one at a time, even where one shard's floor would cut
/// another's rows. With floors shared in the seed this fails on most runs
/// of a single timing; three rounds of every timing make a pass mean it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_seed_cap_does_not_depend_on_shard_timing() {
    let query = query_vector(7);
    let faults = Faults::default();
    let (addrs, _handles) = skewed_fleet(&faults, &query).await;
    let unary = coordinator(&addrs).with_stream_search(false);
    let streamed = coordinator(&addrs)
        .with_stream_search(true)
        .with_stream_hnsw(true);
    let cap = independent_cap(&addrs, &query).await;
    // A race the cap must not depend on is lost only now and then: run
    // every timing more than once.
    for (round, (name, timing)) in (0..3).flat_map(|r| timings().into_iter().map(move |t| (r, t))) {
        let name = format!("round {round}, {name}");
        apply(&faults, timing);
        let one = unary
            .fanout_search("seeded-cap", &query, K, false, &seeded())
            .await
            .unwrap();
        let stream = streamed
            .fanout_stream_search("seeded-cap-stream", &query, K, None, &seeded())
            .await
            .unwrap();
        for (route, measured) in [("unary", one.seeded_cap), ("stream", stream.seeded_cap)] {
            assert_eq!(
                measured.map(f32::to_bits),
                Some(cap.to_bits()),
                "{name} {route}: the cap of shards asked alone"
            );
        }
    }
    faults.heal();
}

/// A streamed `SEEDED_CAP` query measures the same cap as the unary one
/// and its shards' walks prune under it; a `LOCAL_ONLY` stream over the
/// same single-image shards has no floor to prune under.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn streamed_shards_prune_under_the_seed_cap() {
    let faults = Faults::default();
    let (addrs, _handles) = fleet(&faults).await;
    let unary = coordinator(&addrs).with_stream_search(false);
    let streamed = coordinator(&addrs)
        .with_stream_search(true)
        .with_stream_hnsw(true);
    let local_only = RequestFilters {
        floor_prune: Some(true),
        floor_k: Some(K),
        ..Default::default()
    };
    let mut pruned = 0;
    for q in 0..4 {
        let query = query_vector(q);
        let plain = streamed
            .fanout_stream_search("local-stream", &query, K, None, &local_only)
            .await
            .unwrap();
        assert_eq!(plain.seeded_cap, None, "q{q}: LOCAL_ONLY measures no cap");
        assert_eq!(plain.shards_floor_pruned, 0, "q{q}: nothing to prune under");
        let one = unary
            .fanout_search("seeded-cap", &query, K, false, &seeded())
            .await
            .unwrap();
        let stream = streamed
            .fanout_stream_search("seeded-cap-stream", &query, K, None, &seeded())
            .await
            .unwrap();
        assert!(one.seeded_cap.is_some(), "q{q}: the seed proves a cap");
        assert_eq!(
            stream.seeded_cap.map(f32::to_bits),
            one.seeded_cap.map(f32::to_bits),
            "q{q}"
        );
        pruned += stream.shards_floor_pruned;
    }
    assert!(pruned > 0, "no streamed shard pruned under the cap");
}
