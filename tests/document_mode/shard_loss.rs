//! Document mode and lineage collapses over documents split across shards,
//! with a shard lost at each phase: what is left is right, says so, and is
//! never called complete.

use std::collections::{BTreeSet, HashMap};

use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    search_query, selection_query, AddDocumentsRequest, CollapseSpec, DocLineage,
    DocumentChunkOrder, DocumentMode, IntegerValue, LexicalQuery, QueryIssue, QueryRequest,
    QueryResponse, QueryStatus, SearchQuery, SelectionQuery,
};
use pipestream_search::pb::{
    selection_score_strategy::Strategy, BlendScore, CompositeSearchStrategy, RrfScore,
    SelectionOperator, SelectionScoreStrategy,
};
use tonic::{Code, Request};

use crate::common::faulty_node::{serve_faulty, Faults};
use crate::common::{fit_calibration, mock::start_mock_analysis, unit_vectors};

use crate::cluster::{load_shard, ShardGuard, ShardSpec};

const DIM: usize = 32;
const SHARDS: usize = 3;
const SHARD_ROWS: usize = 12;
const ROWS: usize = SHARDS * SHARD_ROWS;

/// Each document has four or five chunks, on at least two shards.
fn parent_of(row: usize) -> u64 {
    100 + ((row * 7) % 8) as u64
}

fn document(row: usize) -> AddDocumentsRequest {
    let zebras = row % 5;
    let text = if zebras == 0 {
        format!("plain chunk {row}")
    } else {
        format!("{} chunk {row}", vec!["zebra"; zebras].join(" "))
    };
    AddDocumentsRequest {
        text,
        integers: vec![IntegerValue {
            field: "year".into(),
            value: row as i64,
        }],
        lineage: Some(DocLineage {
            parent_id: parent_of(row),
            group_id: 7,
            span_start: ((ROWS - row) * 10) as u32,
            span_end: ((ROWS - row) * 10) as u32 + 5,
        }),
        ..Default::default()
    }
}

pub(super) struct Fleet {
    pub(super) coordinator: CoordinatorServiceImpl,
    pub(super) qvec: Vec<f32>,
    pub(super) addrs: Vec<String>,
    pub(super) analysis: String,
    pub(super) faults: Vec<Faults>,
    _handles: Vec<ShardGuard>,
}

pub(super) async fn fleet() -> Fleet {
    let corpus = unit_vectors(ROWS, DIM, 0xD0C5);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let (analysis, mock) = start_mock_analysis().await;
    let mut handles = vec![ShardGuard::from(mock)];
    let (mut addrs, mut faults) = (Vec::new(), Vec::new());
    for shard in 0..SHARDS {
        let start = shard * SHARD_ROWS;
        let spec = ShardSpec {
            config: NodeConfig {
                vector_embedding: pipestream_search::harness::test_embedding(DIM),
                slot_offset: start as u64,
                analysis_addr: Some(analysis.clone()),
                integer_fields: vec!["year".into()],
                ..Default::default()
            },
            backend: Some(pipestream_search::harness::embedded_backend_request(
                DIM, 4, &shift, &scale,
            )),
            docs: (start..start + SHARD_ROWS).map(document).collect(),
            vectors: corpus[start * DIM..(start + SHARD_ROWS) * DIM].to_vec(),
            dim: DIM as u32,
        };
        let fault = Faults::default();
        let node = NodeServiceImpl::new(None, spec.config.clone());
        let (addr, task) = serve_faulty(node, fault.clone()).await;
        load_shard(&addr, spec).await;
        addrs.push(addr);
        faults.push(fault);
        handles.push(task.into());
    }
    let coordinator = CoordinatorServiceImpl::new(addrs.clone())
        .with_bm25(Some(analysis.clone()), Default::default())
        .with_allow_partial_results(true);
    Fleet {
        coordinator,
        qvec: corpus[5 * DIM..6 * DIM].to_vec(),
        addrs,
        analysis,
        faults,
        _handles: handles,
    }
}

/// The selection named `kind`: a leaf, or both leaves fused.
fn selection(kind: &str, qvec: &[f32]) -> SelectionQuery {
    let strategy = match kind {
        "rrf" => Strategy::Rrf(RrfScore::default()),
        "blend" => Strategy::ScoreBlend(BlendScore::default()),
        leaf_kind => return leaf(leaf_kind, qvec),
    };
    SelectionQuery {
        node: Some(selection_query::Node::Composite(CompositeSearchStrategy {
            operator: SelectionOperator::Or as i32,
            clauses: vec![leaf("dense", qvec), leaf("lexical", qvec)],
            scoring: Some(SelectionScoreStrategy {
                strategy: Some(strategy),
            }),
        })),
    }
}

fn leaf(kind: &str, qvec: &[f32]) -> SelectionQuery {
    if kind == "dense" {
        return crate::common::dense_selection(
            "d",
            qvec.to_vec(),
            pipestream_search::pb::DenseExecutionMode::Exhaustive as i32,
            0,
        );
    }
    SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: "t".into(),
            query: Some(search_query::Query::Lexical(LexicalQuery {
                text: "zebra".into(),
                ..Default::default()
            })),
        })),
    }
}

pub(super) fn request(
    kind: &str,
    qvec: &[f32],
    k: u32,
    order: Option<DocumentChunkOrder>,
    partial: bool,
) -> QueryRequest {
    QueryRequest {
        k,
        selection: Some(selection(kind, qvec)),
        // A fused pool is not deepened, so it holds every row.
        selection_k: match kind {
            "rrf" | "blend" => ROWS as u32,
            _ => 0,
        },
        collapse: Some(CollapseSpec {
            column: "parent_id".into(),
            map_key: None,
            inner_hits: 0,
        }),
        document: order.map(|order| DocumentMode {
            max_chunks_per_document: 36,
            chunk_order: order as i32,
        }),
        allow_partial_results: Some(partial),
        ..Default::default()
    }
}

async fn query(
    c: &CoordinatorServiceImpl,
    r: QueryRequest,
) -> Result<QueryResponse, tonic::Status> {
    c.query(Request::new(r)).await.map(|r| r.into_inner())
}

type Doc = (u64, bool, u32, Vec<(u64, u32, u32)>);

fn docs(r: &QueryResponse) -> Vec<Doc> {
    r.groups
        .iter()
        .map(|g| {
            let parent = match g.key.as_ref().and_then(|k| k.value.as_ref()) {
                Some(pipestream_search::pb::sort_value::Value::UnsignedInteger(p)) => *p,
                other => panic!("{other:?}"),
            };
            let hits = g.hits.iter().map(|h| (h.doc_id, h.score.to_bits(), h.rank));
            (parent, g.complete, g.document_chunks, hits.collect())
        })
        .collect()
}

/// A partial answer, checked against the corpus and the answer every shard
/// gave.
struct Check<'a> {
    told: &'a str,
    lost: usize,
    whole: &'a QueryResponse,
    /// Whether the shard was lost after the page was cut, so the page is the
    /// whole one without that shard's documents.
    after_selection: bool,
}

impl Check<'_> {
    fn is_lost(&self, id: u64) -> bool {
        id as usize / SHARD_ROWS == self.lost
    }

    fn answer(&self, partial: &QueryResponse) {
        let told = self.told;
        assert_eq!(partial.status, QueryStatus::Warn as i32, "{told}");
        let named = |issue: &QueryIssue| issue.shard == Some(self.lost as u32);
        assert!(partial.issues.iter().any(named), "{told}");
        assert!(partial.next_cursor.is_empty(), "{told}");
        assert_eq!(partial.hits.len(), partial.groups.len(), "{told}");
        for (i, (hit, group)) in partial.hits.iter().zip(docs(partial)).enumerate() {
            assert_eq!(hit.rank, i as u32 + 1, "{told}");
            assert!(!self.is_lost(hit.doc_id), "{told}");
            assert_eq!(parent_of(hit.doc_id as usize), group.0, "{told}");
            self.document(&group);
        }
        if self.after_selection {
            let ids = |r: &QueryResponse| r.hits.iter().map(|h| h.doc_id).collect::<Vec<_>>();
            let mut expected = ids(self.whole);
            expected.retain(|id| !self.is_lost(*id));
            assert_eq!(ids(partial), expected, "{told}");
        }
    }

    fn document(&self, (parent, complete, count, chunks): &Doc) {
        let told = self.told;
        assert!(!complete, "{told}: document {parent} says complete");
        assert_eq!(*count as usize, chunks.len(), "{told}");
        assert!(
            chunks.iter().zip(1..).all(|(c, rank)| c.2 == rank),
            "{told}"
        );
        let listed: BTreeSet<u64> = chunks.iter().map(|c| c.0).collect();
        let expected: BTreeSet<u64> = (0..ROWS as u64)
            .filter(|id| parent_of(*id as usize) == *parent && !self.is_lost(*id))
            .collect();
        assert_eq!(listed, expected, "{told}: document {parent}");
        if self.after_selection {
            let whole: HashMap<u64, Doc> = docs(self.whole).into_iter().map(|d| (d.0, d)).collect();
            let scored = |chunks: &[(u64, u32, u32)]| -> Vec<(u64, u32)> {
                let kept = chunks.iter().filter(|c| !self.is_lost(c.0));
                kept.map(|c| (c.0, c.1)).collect()
            };
            assert_eq!(
                scored(chunks),
                scored(&whole[parent].3),
                "{told}: order and scores"
            );
        }
    }
}

const ORDERS: [DocumentChunkOrder; 2] = [DocumentChunkOrder::Score, DocumentChunkOrder::Position];

/// Every order, page size and lost shard, with `rpc` refused by that shard,
/// or the whole shard down.
async fn lose_each_shard(fleet: &Fleet, kind: &str, rpc: Option<&'static str>) {
    for order in ORDERS {
        for k in [1u32, 3, 8] {
            let ask = |partial| request(kind, &fleet.qvec, k, Some(order), partial);
            let whole = query(&fleet.coordinator, ask(true)).await.unwrap();
            assert!(docs(&whole).iter().all(|d| d.1));
            for lost in 0..SHARDS {
                match rpc {
                    Some(rpc) => fleet.faults[lost].refuse(rpc, Code::Unavailable),
                    None => fleet.faults[lost].take_down(Code::Unavailable),
                }
                let partial = query(&fleet.coordinator, ask(true)).await;
                let strict = query(&fleet.coordinator, ask(false)).await;
                fleet.faults[lost].heal();
                let told = format!("{kind} {rpc:?} lost {lost} k {k} {order:?}");
                let check = Check {
                    told: &told,
                    lost,
                    whole: &whole,
                    after_selection: rpc == Some("ExpandParents"),
                };
                check.answer(&partial.unwrap_or_else(|e| panic!("{told}: {e:?}")));
                assert_eq!(strict.unwrap_err().code(), Code::Unavailable, "{told}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dense_document_page_goes_on_without_a_shard_lost_at_any_phase() {
    let mut fleet = fleet().await;
    for rpc in [None, Some("StreamSearch"), Some("ExpandParents")] {
        lose_each_shard(&fleet, "dense", rpc).await;
    }
    fleet.coordinator = fleet.coordinator.clone().with_stream_search(false);
    lose_each_shard(&fleet, "dense", Some("SearchShard")).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lexical_document_page_goes_on_without_a_shard_lost_at_any_phase() {
    let mut fleet = fleet().await;
    for rpc in [None, Some("Bm25QueryStream"), Some("ExpandParents")] {
        lose_each_shard(&fleet, "lexical", rpc).await;
    }
    fleet.coordinator = fleet.coordinator.clone().with_bm25_stream(false);
    lose_each_shard(&fleet, "lexical", Some("Bm25Query")).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fused_document_page_goes_on_without_a_shard_lost_at_any_phase() {
    let fleet = fleet().await;
    for kind in ["rrf", "blend"] {
        for rpc in [None, Some("ShardLegs"), Some("ExpandParents")] {
            lose_each_shard(&fleet, kind, rpc).await;
        }
    }
}

/// No group of a collapse says its list is complete while a shard is
/// missing, whatever the inner hits and the pool.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_collapse_group_is_complete_without_a_lost_shard() {
    let fleet = fleet().await;
    let lists = |r: &QueryResponse| -> Vec<(bool, usize)> {
        let groups = r.groups.iter();
        groups.map(|g| (g.complete, g.hits.len())).collect()
    };
    let mut proven = 0;
    for (column, kind) in [
        ("parent_id", "dense"),
        ("parent_id", "lexical"),
        ("group_id", "dense"),
        ("group_id", "lexical"),
        ("parent_id", "rrf"),
        ("parent_id", "blend"),
        ("year", "dense"),
    ] {
        for inner_hits in [1, 2, ROWS as u32] {
            for k in [1, 8] {
                let mut ask = request(kind, &fleet.qvec, k, None, true);
                ask.collapse = Some(CollapseSpec {
                    column: column.into(),
                    map_key: None,
                    inner_hits,
                });
                let told = format!("{column} {kind} inner_hits {inner_hits} k {k}");
                let whole = query(&fleet.coordinator, ask.clone()).await.unwrap();
                proven += lists(&whole).iter().filter(|l| l.0).count();
                fleet.faults[1].take_down(Code::Unavailable);
                let partial = query(&fleet.coordinator, ask).await;
                fleet.faults[1].heal();
                let partial = partial.unwrap_or_else(|e| panic!("{told}: {e:?}"));
                assert_eq!(partial.status, QueryStatus::Warn as i32, "{told}");
                let partial = lists(&partial);
                assert!(!partial.is_empty(), "{told}");
                assert!(partial.iter().all(|l| !l.0), "{told}: {partial:?}");
            }
        }
    }
    assert!(proven > 0, "whole answers do prove some lists");
}

/// The error of a filtered request that lost every shard in the expansion
/// says that they are away, not that the filter's column is unknown.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expansion_no_shard_answers_is_not_a_misspelled_filter() {
    let fleet = fleet().await;
    let mut ask = request(
        "dense",
        &fleet.qvec,
        3,
        Some(DocumentChunkOrder::Score),
        true,
    );
    ask.selection = Some(crate::scenarios::filtered(&fleet.qvec, "year >= 9"));
    query(&fleet.coordinator, ask.clone()).await.unwrap();
    for faults in &fleet.faults {
        faults.refuse("ExpandParents", Code::Unavailable);
    }
    let away = query(&fleet.coordinator, ask).await.unwrap_err();
    assert_eq!(away.code(), Code::Unavailable, "{away:?}");
}
