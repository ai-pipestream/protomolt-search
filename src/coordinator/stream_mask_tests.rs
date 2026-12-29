//! One skip set per streaming request: `shard_pruning` changes right
//! before or right after the request reads which shards the placement
//! tree skips, and the request still opens, awaits and reports the
//! shards of its one reading, with the filter each of them was sent.

use super::lexical_leg::HybridAnswer;
use super::*;
use crate::node::{Bm25Shard, NodeConfig, NodeServiceImpl};
#[cfg(feature = "net")]
use crate::pb::node_service_client::NodeServiceClient;
use crate::placement::{Placement, PlacementNodeConfig, PlacementTreeConfig};
use crate::postings::{AnalyzedDoc, Bm25Store, ColumnKind};
use open_hooks::Point;

const DIM: usize = 16;
const K: u32 = 4;

/// A filter whose answer is two rows, pruned or not.
#[derive(Clone, Copy)]
struct Filter {
    name: &'static str,
    cel: &'static str,
    /// The shards pruning skips for it.
    skips: [bool; 2],
}

/// Skips shard 0 (the rows before 2000) when pruning is on.
const RECENT: Filter = Filter {
    name: "recent",
    cel: "year >= 2000",
    skips: [true, false],
};

/// Skips no shard, but shard 0's leaf implies it, so pruning sends
/// shard 0 no filter and counts the clause as resolved there.
const OLD: Filter = Filter {
    name: "old",
    cel: "year < 2000",
    skips: [false, false],
};

/// Shard 0's leaf implies the first clause, so pruning sends shard 0
/// only the second, and its one flag stands for the request's second
/// leaf. Only shard 0 holds `era`: a flag read in the wrong order
/// leaves `era` unresolved, which the coordinator refuses and the relay reports in its summary.
const ERA: Filter = Filter {
    name: "era",
    cel: "year < 2000 && era >= 0",
    skips: [false, false],
};

/// A shard holding one row per year, each with the word "word", and
/// each of `columns` (`year`, `era`) set from the year.
fn shard(offset: u64, years: &[i64], columns: &[&str]) -> NodeServiceImpl {
    let mut store = Bm25Store::new().with_columns(ColumnKind::Integer, columns);
    for (row, &year) in years.iter().enumerate() {
        let row = row as u32;
        let body = AnalyzedDoc::body(vec![("word".into(), 1, vec![(0, 4)])], 1);
        store.add_document(row, "word".into(), body);
        for (column, &name) in columns.iter().enumerate() {
            let value = match name {
                "year" => year,
                "era" => year - 1900,
                other => panic!("no value for column {other}"),
            };
            store.set_integer(column, row, value);
        }
    }
    let vectors = vec![0.25; years.len() * DIM];
    let config = crate::vector::embedded_turbovec_config(4, &[0.0; DIM], &[1.0; DIM]).unwrap();
    let mut index = crate::vector::VectorIndex::from_backend_config(DIM, &config).unwrap();
    index.add(&vectors, DIM).unwrap();
    let config = NodeConfig {
        slot_offset: offset,
        integer_fields: columns.iter().map(|&column| column.into()).collect(),
        vector_embedding: crate::harness::test_embedding(DIM),
        ..Default::default()
    };
    NodeServiceImpl::new(Some(index), config).with_bm25(Some(Bm25Shard::Building(store)))
}

/// Shard 0 holds the old rows, with an `era`; shard 1 the recent ones.
fn fleet() -> [NodeServiceImpl; 2] {
    [
        shard(0, &[1990, 1995], &["year", "era"]),
        shard(100, &[2010, 2015], &["year"]),
    ]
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
        .with_vector_field("vector", crate::harness::TEST_MODEL)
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

/// One case: a filter, the starting `shard_pruning`, and the point in the request where it flips.
#[derive(Clone, Copy)]
struct Case {
    filter: Filter,
    pruning: bool,
    point: Point,
}

impl Case {
    /// Each filter, from each starting setting, flipped at each point.
    fn over(filters: &[Filter]) -> Vec<Case> {
        let mut cases = Vec::new();
        for &filter in filters {
            for pruning in [false, true] {
                for point in [Point::BeforeMask, Point::AfterMask] {
                    cases.push(Case {
                        filter,
                        pruning,
                        point,
                    });
                }
            }
        }
        cases
    }

    fn id(self, path: &str) -> String {
        let Case {
            filter,
            pruning,
            point,
        } = self;
        format!("mask-{path}-{}-{pruning}-{point:?}", filter.name)
    }

    /// The setting the request's one reading sees: already flipped when
    /// the flip comes before it.
    fn read(self) -> bool {
        self.pruning != (self.point == Point::BeforeMask)
    }

    /// The shards that reading opens, awaits and reports.
    fn kept(self) -> Vec<bool> {
        let read = self.read();
        self.filter.skips.map(|skip| !(skip && read)).to_vec()
    }

    fn consulted(self) -> usize {
        self.kept().into_iter().filter(|&kept| kept).count()
    }

    /// Flip `shard_pruning` on `coordinator` at this case's point of the
    /// request `request_id`.
    fn flip(self, coordinator: &CoordinatorServiceImpl, request_id: &str) {
        let knobs = Arc::clone(coordinator.knobs());
        let flipped = (!self.pruning).to_string();
        open_hooks::at(request_id, self.point, move || {
            knobs.set("shard_pruning", &flipped).unwrap();
        });
    }
}

/// Which shards the first fan-out of `request_id` asked.
fn opened(request_id: &str) -> Vec<bool> {
    open_hooks::opened(request_id).expect("the request opened a fan-out")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_search_keeps_the_skip_set_it_read() {
    for collapse in [false, true] {
        for case in Case::over(&[RECENT, OLD, ERA]) {
            let coordinator = local(case.pruning);
            let id = case.id(if collapse { "collapse" } else { "rows" });
            case.flip(&coordinator, &id);
            let request = SearchRequest {
                field: "vector".into(),
                embedding_model: crate::harness::TEST_MODEL.into(),
                request_id: id.clone(),
                k: K,
                vector: vec![0.25; DIM],
                filter: case.filter.cel.into(),
                collapse_parents: collapse,
                ..Default::default()
            };
            let (response, exec) = coordinator
                .search_with_evidence(request, false, None)
                .await
                .unwrap_or_else(|e| panic!("{id}: {e}"));
            assert_eq!(opened(&id), case.kept(), "{id}: opened");
            // The evidence lists the shards the run consulted, no more.
            assert_eq!(
                exec.evidence.shards.len(),
                case.consulted(),
                "{id}: evidence"
            );
            let hits = if collapse {
                response.groups.len()
            } else {
                response.hits.len()
            };
            assert_eq!(hits, 2, "{id}: hits");
        }
    }
}

#[tokio::test]
async fn a_stream_open_refuses_a_mask_over_other_shards() {
    let coordinator = local(true);
    let filters = RequestFilters::compile(&[], RECENT.cel).unwrap();
    // Each half of the mask on its own, then both, is off by one shard.
    for (skipped, implied) in [(2, 1), (1, 2), (1, 1)] {
        let open = StreamOpen::new(
            "mask-length",
            &[0.25; DIM],
            None,
            Some(K),
            false,
            &filters,
            None,
        );
        let mask = crate::placement::ShardMask {
            skipped: vec![false; skipped],
            known: Vec::new(),
            implied: vec![Vec::new(); implied],
        };
        let error = coordinator
            .open_stream_context(open.unwrap(), Some(&mask))
            .err()
            .unwrap_or_else(|| panic!("{skipped} and {implied} entries for two shards"));
        assert_eq!(error.code(), tonic::Code::Internal);
        assert_eq!(
            error.message(),
            format!(
                "a skip mask with {skipped} skip flags and {implied} implied-clause lists \
                 for a fan-out over 2 shards"
            )
        );
    }
}

#[tokio::test]
async fn a_streamed_search_refuses_a_mask_over_other_shards_before_reading_it() {
    let mut coordinator = local(true);
    // The placement codes one shard of two, so the mask covers one.
    coordinator.placement_codes.truncate(1);
    let filters = RequestFilters::compile(&[], RECENT.cel).unwrap();
    let error = coordinator
        .run_stream_query(super::stream_run::StreamQuery {
            request_id: "mask-length-run",
            vector: &[0.25; DIM],
            k: K,
            initial_floor: None,
            filters: &filters,
            collect: super::stream_run::Collect::Rows,
        })
        .await
        .err()
        .expect("a mask over one of two shards");
    assert_eq!(error.code(), tonic::Code::Internal, "{error}");
    assert_eq!(
        error.message(),
        "a skip mask with 1 skip flags and 1 implied-clause lists for a fan-out over 2 shards"
    );
}

/// A hybrid query for "word" near the fleet's vectors, fused by `mode`.
fn hybrid_legs(mode: FusionMode) -> HybridLegs {
    HybridLegs {
        leg_k: K,
        vector_weight: 1.0,
        bm25_weight: 1.0,
        rrf_k: 60.0,
        fusion_mode: mode,
        normalization: fusion::Normalization::MinMax,
        combination: fusion::Combination::Arithmetic,
        min_vector_score: 0.0,
    }
}

fn hybrid_request() -> HybridSearchRequest {
    HybridSearchRequest {
        field: "vector".into(),
        embedding_model: crate::harness::TEST_MODEL.into(),
        text: "word".into(),
        vector: vec![0.25; DIM],
        analysis: Some(crate::analyzer::body_spec()),
        ..Default::default()
    }
}

#[cfg(feature = "net")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_decomposed_hybrid_keeps_the_skip_set_its_lexical_legs_used() {
    for case in Case::over(&[RECENT, OLD, ERA]) {
        let coordinator = local(case.pruning);
        let id = case.id("decomposed");
        case.flip(&coordinator, &id);
        let request = hybrid_request();
        let filters = RequestFilters::compile(&[], case.filter.cel).unwrap();
        let legs = hybrid_legs(FusionMode::Decomposed);
        let query = HybridQuery::from_request(&id, &request, K, legs, &filters).unwrap();
        let HybridAnswer { hits, exec, .. } = coordinator
            .fanout_hybrid_with_terms(query)
            .await
            .unwrap_or_else(|e| panic!("{id}: {e}"));
        assert_eq!(opened(&id), case.kept(), "{id}: opened");
        assert_eq!(
            exec.evidence.shards.len(),
            case.consulted(),
            "{id}: evidence"
        );
        assert_eq!(hits.len(), 2, "{id}: hits");
    }
}

/// The global-rank, two-level and decomposed fusions each map a shard's
/// known flags over the tree that shard was sent, pruned by its
/// placement leaf or not.
#[cfg(feature = "net")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_hybrid_fusion_reads_flags_over_the_tree_a_shard_was_sent() {
    let modes = [
        FusionMode::GlobalRank,
        FusionMode::TwoLevel,
        FusionMode::Decomposed,
    ];
    for mode in modes {
        for filter in [RECENT, OLD, ERA] {
            for pruning in [false, true] {
                let coordinator = local(pruning);
                let id = format!("fusion-{mode:?}-{}-{pruning}", filter.name);
                let request = hybrid_request();
                let filters = RequestFilters::compile(&[], filter.cel).unwrap();
                let query =
                    HybridQuery::from_request(&id, &request, K, hybrid_legs(mode), &filters)
                        .unwrap();
                let HybridAnswer { hits, .. } = coordinator
                    .fanout_hybrid_with_terms(query)
                    .await
                    .unwrap_or_else(|e| panic!("{id}: {e}"));
                assert_eq!(hits.len(), 2, "{id}: hits");
            }
        }
    }
}

/// One relayed `StreamSearch` of the rows `filter` admits, read to the
/// relay's summary; the request lane stays open until then.
#[cfg(feature = "net")]
async fn relay_scan(
    relay: &str,
    request_id: &str,
    filter: Filter,
    collapse: bool,
) -> Result<StreamSearchSummary, Status> {
    let mut client = NodeServiceClient::connect(relay.to_string()).await.unwrap();
    let start = StartStreamSearch {
        vector_field: "vector".into(),
        embedding_model: crate::harness::TEST_MODEL.into(),
        request_id: request_id.into(),
        vector: vec![0.25; DIM],
        candidate_depth: Some(K),
        collapse_parents: collapse,
        filter: crate::cel::compile_filter(filter.cel).unwrap(),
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
        for case in Case::over(&[RECENT, OLD, ERA]) {
            let coordinator = placed(CoordinatorServiceImpl::new(children.clone()), case.pruning);
            let id = case.id(if collapse {
                "relay-collapse"
            } else {
                "relay-rows"
            });
            case.flip(&coordinator, &id);
            let (relay, _service, task) = crate::harness::start_relay_over(coordinator).await;
            let summary = relay_scan(&relay, &id, case.filter, collapse)
                .await
                .unwrap_or_else(|e| panic!("{id}: {e}"));
            let whole = crate::pb::QueryStatus::Success as i32;
            assert_eq!(summary.status, whole, "{id}: whole");
            assert_eq!(opened(&id), case.kept(), "{id}: opened");
            assert_eq!(summary.emitted, 2, "{id}: the filter's two rows");
            // Shard 1 holds `year` and shard 0 `era`, so the relay
            // reports every leaf of the request's tree resolved.
            let leaves = if case.filter.name == "era" { 2 } else { 1 };
            assert_eq!(
                summary.filter_columns_known,
                vec![true; leaves],
                "{id}: known"
            );
            task.abort();
        }
    }
    for task in tasks {
        task.abort();
    }
}

#[cfg(feature = "net")]
mod clustered;
mod profile;
