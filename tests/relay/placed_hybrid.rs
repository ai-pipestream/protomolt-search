//! A hybrid search with a filter over a relay whose children are placed by
//! a tree: both calls of a shard leave out the children the filter rules
//! out, so their data versions agree and neither call is repeated.

use super::*;
use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::harness::{test_embedding, TEST_MODEL};
use pipestream_search::node::{Bm25Shard, NodeServiceImpl};
use pipestream_search::pb::{HybridLegOptions, HybridSearchRequest};
use pipestream_search::placement::{Placement, PlacementNodeConfig, PlacementTreeConfig};
use pipestream_search::postings::{AnalyzedDoc, Bm25Store, ColumnKind};

/// Per case: the filter, and the calls each shard gets on either route.
/// The leaf of shard 0 implies `year < 2000`, so it is sent that filter
/// without the clause, and the flags it answers with stand for the rest.
const CASES: [(&str, [usize; 2]); 5] = [
    ("", [1, 1]),
    ("year >= 2000", [0, 1]),
    ("year < 2000", [1, 1]),
    ("year < 2000 && era >= 90", [1, 1]),
    ("year >= 2000 && year < 2012", [0, 1]),
];

/// A shard with one row a year. Only the old rows have an `era`.
pub(super) fn shard(
    first: usize,
    years: &[i64],
    columns: &[&str],
    vectors: &[f32],
) -> NodeServiceImpl {
    shard_with_lanes(0, first, years, columns, vectors)
}

/// The same with `lanes` for exact scores, shared by the shards that have as many.
pub(super) fn shard_with_lanes(
    lanes: usize,
    first: usize,
    years: &[i64],
    columns: &[&str],
    vectors: &[f32],
) -> NodeServiceImpl {
    let mut store = Bm25Store::new().with_columns(ColumnKind::Integer, columns);
    for (row, year) in years.iter().enumerate() {
        let words = vec![("word".into(), 1 + row as u32 % 2, vec![(0, 4)])];
        store.add_document(row as u32, "word".into(), AnalyzedDoc::body(words, 2));
        for (column, name) in columns.iter().enumerate() {
            let value = if *name == "era" { year - 1900 } else { *year };
            store.set_integer(column, row as u32, value);
        }
    }
    let mut index = VectorIndex::create(EMBEDDED_TURBOVEC, DIM, BIT_WIDTH).unwrap();
    let rows = first * DIM..(first + years.len()) * DIM;
    index.add(&vectors[rows], DIM).unwrap();
    let config = NodeConfig {
        slot_offset: first as u64,
        rerank_parallel: lanes,
        integer_fields: columns.iter().map(|column| column.to_string()).collect(),
        vector_embedding: test_embedding(DIM),
        ..Default::default()
    };
    NodeServiceImpl::new(Some(index), config).with_bm25(Some(Bm25Shard::Building(store)))
}

/// Shard 0 of `coordinator` holds the rows before 2000, shard 1 the rest.
pub(super) fn placed(coordinator: CoordinatorServiceImpl) -> CoordinatorServiceImpl {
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
        .with_topology_generation(1)
        .with_shard_pruning(true)
        .with_hot_topology_placed(vec![Some((0, u64::MAX)); 2], Some((tree, codes.to_vec())))
        .unwrap()
}

pub(super) fn over(addrs: Vec<String>, stream: bool) -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::new(addrs)
        .with_bm25(Some(NATIVE_ANALYSIS_BACKEND.into()), Default::default())
        .with_vector_field("vector", TEST_MODEL)
        .with_stream_search(stream)
}

/// The rows with `word`, and those near the first of `vectors`.
pub(super) fn asking(vectors: &[f32], filter: &str, mode: FusionMode) -> HybridSearchRequest {
    HybridSearchRequest {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        text: "word".into(),
        vector: vectors[..DIM].to_vec(),
        k: 5,
        filter: filter.into(),
        analysis: Some(body_spec()),
        legs: Some(HybridLegOptions {
            fusion_mode: mode as i32,
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_filtered_hybrid_over_placed_children_asks_each_one_once_for_either_leg() {
    let vectors = unit_vectors(8, DIM, 0x510_0346);
    let calls: [Faults; 2] = Default::default();
    let old = shard(0, &[1990, 1993, 1995, 1999], &["year", "era"], &vectors);
    let rest = shard(4, &[2000, 2010, 2015, 2020], &["year"], &vectors);
    let (old, _old) = serve_faulty(old, calls[0].clone()).await;
    let (rest, _rest) = serve_faulty(rest, calls[1].clone()).await;
    let shards = vec![old, rest];
    let below = placed(CoordinatorServiceImpl::new(shards.clone()));
    let (near, _, _near) = start_relay_over(below).await;
    let (far, _, _far) = start_relay(vec![near.clone()]).await;
    let asked = || {
        let calls = calls.each_ref();
        calls.map(|shard| ["StreamSearch", "ShardLegs"].map(|rpc| shard.calls(rpc)))
    };
    let bits = |hits: Vec<HybridHit>| -> Vec<(u64, u32)> {
        let hits = hits.iter();
        hits.map(|hit| (hit.doc_id, hit.fused_score.to_bits()))
            .collect()
    };
    for (filter, opened) in CASES {
        for mode in [FusionMode::GlobalRank, FusionMode::ScoreBlend] {
            let search = async |coordinator: CoordinatorServiceImpl| {
                let request = asking(&vectors, filter, mode);
                let answer = coordinator.hybrid_search(tonic::Request::new(request));
                bits(answer.await.unwrap().into_inner().hits)
            };
            let flat = search(over(shards.clone(), false)).await;
            assert!(!flat.is_empty(), "{filter}");
            for (level, relay) in [("one level", &near), ("two levels", &far)] {
                let case = format!("{filter:?} {mode:?} {level}");
                let before = asked();
                assert_eq!(
                    search(over(vec![relay.clone()], true)).await,
                    flat,
                    "{case}"
                );
                let mut want = before;
                for (calls, opened) in want.iter_mut().zip(opened) {
                    *calls = calls.map(|calls| calls + opened);
                }
                assert_eq!(asked(), want, "{case}");
                let one_call = search(over(vec![relay.clone()], false)).await;
                assert_eq!(one_call, flat, "{case}, one call");
            }
        }
    }
}

/// The leaf of shard 0 implies the clause, so that shard is not sent it, and
/// shard 1 has no such column. The placement knows the column all the same:
/// the filter is no misspelt one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_that_only_the_placement_vouches_for_is_known() {
    let vectors = unit_vectors(8, DIM, 0x510_0348);
    let old = shard(0, &[1990, 1993, 1995, 1999], &["year"], &vectors);
    let rest = shard(4, &[2000, 2010, 2015, 2020], &["decade"], &vectors);
    let (old, _old) = serve_faulty(old, Faults::default()).await;
    let (rest, _rest) = serve_faulty(rest, Faults::default()).await;
    let below = placed(CoordinatorServiceImpl::new(vec![old, rest]));
    let (relay, _, _relay) = start_relay_over(below).await;
    for stream in [true, false] {
        let request = asking(&vectors, "year < 2000", FusionMode::GlobalRank);
        let answer = over(vec![relay.clone()], stream);
        let answer = answer.hybrid_search(tonic::Request::new(request)).await;
        let hits = answer.unwrap().into_inner().hits;
        assert_eq!(hits.len(), 4, "streamed: {stream}");
        assert!(hits.iter().all(|hit| hit.doc_id < 4));
    }
}
