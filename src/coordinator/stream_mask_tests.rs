//! One skip set per streaming request: `shard_pruning` changes
//! after the request fixed which shards the placement tree skips and
//! before the stream opens, and the request still opens, awaits and
//! reports exactly that set.

use super::*;
use crate::node::{Bm25Shard, NodeConfig, NodeServiceImpl};
#[cfg(feature = "net")]
use crate::pb::node_service_client::NodeServiceClient;
use crate::placement::{Placement, PlacementNodeConfig, PlacementTreeConfig};
use crate::postings::{AnalyzedDoc, Bm25Store, ColumnKind};

const DIM: usize = 16;
const K: u32 = 4;
/// Skips shard 0 (the rows before 2000) when pruning is on.
const RECENT: &str = "year >= 2000";

/// A shard holding one row per year, each with the word "word".
fn shard(offset: u64, years: &[i64]) -> NodeServiceImpl {
    let mut store = Bm25Store::new().with_columns(ColumnKind::Integer, &["year"]);
    for (row, &year) in years.iter().enumerate() {
        let row = row as u32;
        let body = AnalyzedDoc::body(vec![("word".into(), 1, vec![(0, 4)])], 1);
        store.add_document(row, "word".into(), body);
        store.set_integer(0, row, year);
    }
    let vectors = vec![0.25; years.len() * DIM];
    let config = crate::vector::embedded_turbovec_config(4, &[0.0; DIM], &[1.0; DIM]).unwrap();
    let mut index = crate::vector::VectorIndex::from_backend_config(DIM, &config).unwrap();
    index.add(&vectors, DIM).unwrap();
    let config = NodeConfig {
        slot_offset: offset,
        integer_fields: vec!["year".into()],
        ..Default::default()
    };
    NodeServiceImpl::new(Some(index), config).with_bm25(Some(Bm25Shard::Building(store)))
}

/// Shard 0 holds the old rows, shard 1 the recent ones.
fn fleet() -> [NodeServiceImpl; 2] {
    [shard(0, &[1990, 1995]), shard(100, &[2010, 2015])]
}

/// `coordinator` placed by year: shard 0 is the "old" leaf, shard 1 the
/// rest, with `shard_pruning` set to `pruning`.
fn placed(coordinator: CoordinatorServiceImpl, pruning: bool) -> CoordinatorServiceImpl {
    let leaf = |name: &str, cel: Option<&str>| PlacementNodeConfig {
        name: name.into(),
        cel: cel.map(str::to_string),
        shards: 1,
        ..Default::default()
    };
    let tree = PlacementTreeConfig {
        column: "placement".into(),
        level_bits: 0,
        nodes: vec![leaf("old", Some("year < 2000")), leaf("rest", None)],
    };
    let placement = Placement::validate(&tree).unwrap();
    let codes = ["old", "rest"].map(|name| Some(placement.leaf_by_name(name).unwrap().code));
    coordinator
        .with_bm25(
            Some(crate::analyzer::NATIVE_ANALYSIS_BACKEND.into()),
            Default::default(),
        )
        .with_stream_search(true)
        .with_topology_generation(1)
        .with_shard_pruning(pruning)
        .with_hot_topology_placed(vec![Some((0, u64::MAX)); 2], Some((tree, codes.to_vec())))
        .unwrap()
}

/// The in-process fleet behind a placed coordinator.
fn local(pruning: bool) -> CoordinatorServiceImpl {
    let nodes = fleet().map(Arc::new).to_vec();
    placed(CoordinatorServiceImpl::with_local_nodes(nodes), pruning)
}

/// Flip `shard_pruning` on `coordinator` right after the request
/// `request_id` read it, before its stream opens.
fn flip_after_mask(coordinator: &CoordinatorServiceImpl, request_id: &str) {
    let knobs = Arc::clone(coordinator.knobs());
    let flipped = (!knobs.shard_pruning()).to_string();
    open_hooks::after_mask(request_id, move || {
        knobs.set("shard_pruning", &flipped).unwrap();
    });
}

/// The shards a request opens and awaits when it skips under `pruning`.
fn kept(pruning: bool) -> Vec<bool> {
    vec![!pruning, true]
}

/// What the stream open of `request_id` opened.
fn opened(request_id: &str) -> Vec<bool> {
    open_hooks::opened(request_id).expect("the request opened a fan-out")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_search_keeps_the_skip_set_it_started_with() {
    for collapse in [false, true] {
        for pruning in [false, true] {
            let coordinator = local(pruning);
            let id = format!("mask-stream-{collapse}-{pruning}");
            flip_after_mask(&coordinator, &id);
            let request = SearchRequest {
                request_id: id.clone(),
                k: K,
                vector: vec![0.25; DIM],
                filter: RECENT.into(),
                collapse_parents: collapse,
                ..Default::default()
            };
            let (response, exec) = coordinator
                .search_with_evidence(request, false)
                .await
                .unwrap_or_else(|e| panic!("{id}: {e}"));
            assert_eq!(opened(&id), kept(pruning), "{id}: opened");
            // The evidence lists the shards the run consulted, no more.
            let consulted = kept(pruning).into_iter().filter(|&kept| kept).count();
            assert_eq!(exec.evidence.shards.len(), consulted, "{id}: evidence");
            // Shard 1's two rows answer either way.
            let hits = if collapse {
                response.groups.len()
            } else {
                response.hits.len()
            };
            assert_eq!(hits, 2, "{id}: hits");
        }
    }
}

#[cfg(feature = "net")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_decomposed_hybrid_keeps_the_skip_set_its_lexical_legs_used() {
    for pruning in [false, true] {
        let coordinator = local(pruning);
        let id = format!("mask-decomposed-{pruning}");
        flip_after_mask(&coordinator, &id);
        let request = HybridSearchRequest {
            text: "word".into(),
            vector: vec![0.25; DIM],
            analysis: Some(crate::analyzer::body_spec()),
            ..Default::default()
        };
        let filters = RequestFilters::compile(&[], RECENT).unwrap();
        let legs = HybridLegs {
            leg_k: K,
            vector_weight: 1.0,
            bm25_weight: 1.0,
            rrf_k: 60.0,
            fusion_mode: FusionMode::Decomposed,
            normalization: fusion::Normalization::MinMax,
            combination: fusion::Combination::Arithmetic,
            min_vector_score: 0.0,
        };
        let query = HybridQuery::from_request(&id, &request, K, legs, &filters).unwrap();
        let (hits, _, exec) = coordinator
            .fanout_hybrid_with_terms(query)
            .await
            .unwrap_or_else(|e| panic!("{id}: {e}"));
        assert_eq!(opened(&id), kept(pruning), "{id}: opened");
        let consulted = kept(pruning).into_iter().filter(|&kept| kept).count();
        assert_eq!(exec.evidence.shards.len(), consulted, "{id}: evidence");
        assert_eq!(hits.len(), 2, "{id}: hits");
    }
}

/// One relayed `StreamSearch` of the recent rows, read to the relay's
/// summary; the request lane stays open until then.
#[cfg(feature = "net")]
async fn relay_scan(
    relay: &str,
    request_id: &str,
    collapse: bool,
) -> Result<StreamSearchSummary, Status> {
    let mut client = NodeServiceClient::connect(relay.to_string()).await.unwrap();
    let start = StartStreamSearch {
        request_id: request_id.into(),
        vector: vec![0.25; DIM],
        candidate_depth: Some(K),
        collapse_parents: collapse,
        filter: crate::cel::compile_filter(RECENT).unwrap(),
        ..Default::default()
    };
    let (lane, requests) = mpsc::channel(1);
    lane.send(StreamSearchRequest {
        payload: Some(stream_search_request::Payload::Start(start)),
    })
    .await
    .unwrap();
    let mut stream = client
        .stream_search(ReceiverStream::new(requests))
        .await?
        .into_inner();
    while let Some(message) = stream.message().await? {
        if let Some(stream_search_response::Payload::Summary(summary)) = message.payload {
            drop(lane);
            return Ok(summary);
        }
    }
    Err(Status::internal("the relay closed without a summary"))
}

#[cfg(feature = "net")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_relay_awaits_the_children_it_opened() {
    let mut children = Vec::new();
    let mut tasks = Vec::new();
    for node in fleet() {
        let (addr, task) = crate::harness::serve_node(node).await;
        children.push(addr);
        tasks.push(task);
    }
    for collapse in [false, true] {
        for pruning in [false, true] {
            let coordinator = placed(CoordinatorServiceImpl::new(children.clone()), pruning);
            let id = format!("mask-relay-{collapse}-{pruning}");
            flip_after_mask(&coordinator, &id);
            let (relay, _service, task) = crate::harness::start_relay_over(coordinator).await;
            let summary = relay_scan(&relay, &id, collapse)
                .await
                .unwrap_or_else(|e| panic!("{id}: {e}"));
            assert!(summary.completed, "{id}: completed");
            assert_eq!(opened(&id), kept(pruning), "{id}: opened");
            assert_eq!(summary.emitted, 2, "{id}: shard 1's rows");
            task.abort();
        }
    }
    for task in tasks {
        task.abort();
    }
}
