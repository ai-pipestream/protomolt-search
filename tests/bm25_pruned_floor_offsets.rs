//! Mid-scan live-floor heap eviction and offset-decoding gates across pruned BM25 scorers and callers.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use pipestream_search::{
    analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND},
    bm25::{self, Bm25Params, CorpusStats, FieldQuery, FusedDoc, FusedTermOffset, ScoredDoc, TopK},
    coordinator::CoordinatorServiceImpl,
    live_docs::LiveDocs,
    node::{segments_root, Bm25Shard, NodeConfig, NodeServiceImpl},
    pb::{
        node_service_server::NodeService, search_service_server::SearchService, Bm25QueryRequest,
        Bm25SearchRequest, HighlightMode, HighlightSpec, HybridShardRequest, ShardLegsRequest,
    },
    postings::*,
    segmented::SegmentedShard,
    segments::{SegmentCatalog, SegmentSource},
};
use tonic::{Code, Request};

const P_BODY: Bm25Params = Bm25Params { k1: 1.2, b: 0.75 };
const P_TITLE: Bm25Params = Bm25Params { k1: 0.9, b: 0.5 };

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!("bm25_floor_off_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct SpyIndex<'a>(&'a dyn Bm25Index, &'a AtomicUsize);

macro_rules! forward_index {
    ($($name:ident(&self $(, $arg:ident: $ty:ty)*) -> $ret:ty;)*) => {
        $(fn $name(&self $(, $arg: $ty)*) -> $ret { self.0.$name($($arg),*) })*
    };
}

impl Bm25Index for SpyIndex<'_> {
    forward_index! {
        doc_count(&self) -> u64;
        total_doc_length(&self) -> u64;
        doc_length(&self, doc_id: u32) -> u32;
        df(&self, term: &str) -> u32;
        for_each_posting(&self, term: &str, f: &mut PostingCallback<'_>) -> ();
        for_each_doc_tf(&self, term: &str, f: &mut dyn FnMut(u32, u32)) -> ();
        impacts(&self, term: &str) -> Option<ImpactCursor<'_>>;
        text(&self, doc_id: u32) -> Option<String>;
        lineage(&self, doc_id: u32) -> Option<DocLineage>;
        expand_prefix(&self, prefix: &str, cap: usize) -> Result<Vec<String>, usize>;
        suggest_prefix(&self, prefix: &str, cap: usize) -> Result<Vec<(String, u32)>, usize>;
        prefix_terms(&self, prefix: &str) -> Box<dyn Iterator<Item = String> + '_>;
    }
    fn posting_offsets(&self, term: &str, doc_id: u32) -> Vec<(u32, u32)> {
        self.1.fetch_add(1, Ordering::Relaxed);
        self.0.posting_offsets(term, doc_id)
    }
}

fn build_store(n_docs: u32, late_winners: &[u32]) -> Bm25Store {
    let mut store = Bm25Store::with_text_fields(&["body", "title"]).with_sentences(&["body"]);
    let cut = "Alpha motion filed.".len() as u32;
    for doc in 0..n_docs {
        let win = late_winners.contains(&doc);
        let text = if win {
            "Alpha motion filed.\nZeta ruling governs."
        } else {
            "Alpha motion filed.\nBeta docket entry."
        };
        let mut body = vec![("alpha".into(), 1 + (doc % 3), vec![(0, 5)])];
        let mut title = vec![("alpha".into(), 1, vec![(0, 5)])];
        if win {
            body.push(("zeta".into(), 3, vec![(20, 24)]));
            title.push(("delta".into(), 2, vec![(6, 11)]));
        }
        let sentences = Some(vec![(0, cut), (cut + 1, text.len() as u32)]);
        let mk = |terms: DocTerms, sentences| {
            let length = terms.iter().map(|(_, tf, _)| *tf).sum();
            AnalyzedField {
                terms,
                length,
                sentences,
                ..Default::default()
            }
        };
        let fields = vec![mk(body, sentences), mk(title, None)];
        store.add_document(
            doc,
            text.to_string(),
            AnalyzedDoc {
                fields,
                ..Default::default()
            },
        );
    }
    store
}

fn stats_for(index: &dyn Bm25Index, doc_count: u64, terms: &[String]) -> CorpusStats {
    CorpusStats {
        doc_count,
        total_doc_length: index.total_doc_length(),
        dfs: terms.iter().map(|t| index.df(t)).collect(),
    }
}

fn two_fields<'a>(
    f0: &'a dyn Bm25Index,
    f1: &'a dyn Bm25Index,
    n: u64,
    body: &'a [String],
    title: &'a [String],
) -> [FieldQuery<'a>; 2] {
    let mk = |i: &'a dyn Bm25Index, t: &'a [String], p, w| FieldQuery {
        index: i,
        terms: t,
        stats: stats_for(i, n, t),
        params: p,
        weight: w,
    };
    [mk(f0, body, P_BODY, 1.0), mk(f1, title, P_TITLE, 1.7)]
}

type FlatOff = (usize, Vec<(u32, u32)>);

fn sig_flat(docs: &[ScoredDoc]) -> Vec<(u32, u64, &[FlatOff])> {
    docs.iter()
        .map(|d| (d.doc_id, d.score.to_bits(), d.term_offsets.as_slice()))
        .collect()
}

fn sig_fused(docs: &[FusedDoc]) -> Vec<(u32, u64, &[FusedTermOffset])> {
    docs.iter()
        .map(|d| (d.doc_id, d.score.to_bits(), d.term_offsets.as_slice()))
        .collect()
}

#[test]
fn mid_scan_live_floor_raise_evicts_pre_raise_entries_and_gates_offsets() {
    let dir = TempDir::new("partial_evict");
    let store = build_store(600, &[520, 560]);
    let path = dir.0.join("shard.bm25");
    store.save(&path).unwrap();
    let reader = Bm25Reader::open(&path).unwrap();
    assert!(reader.has_impacts("alpha"));

    let terms = vec!["alpha".to_string(), "zeta".to_string()];
    let stats = stats_for(&reader, reader.doc_count(), &terms);
    let full = bm25::top_k_exhaustive(&store, &terms, &stats, P_BODY, 8);
    assert_eq!((full[0].doc_id, full[1].doc_id), (520, 560));
    let raised = bm25::floor_seed(full[1].score as f32);
    assert!(f64::from(raised) > full[2].score);

    let offsets = AtomicUsize::new(0);
    let spy = SpyIndex(&reader, &offsets);
    let mut saw_full = false;
    let mut hook = |polled: Option<f32>| {
        saw_full |= polled.is_some();
        polled.is_some().then_some(raised)
    };
    let live_req = TopK::new(8).live(Some(&mut hook));
    let got = bm25::top_k(&spy, &terms, &stats, P_BODY, live_req);
    let floor_req = TopK::new(8).floor(f64::from(raised));
    let want = bm25::top_k_exhaustive(&store, &terms, &stats, P_BODY, floor_req);
    assert!(saw_full && got.len() == 2 && offsets.load(Ordering::Relaxed) == 4);
    assert_eq!(sig_flat(&got), sig_flat(&want));
    assert_fused_mid_scan_eviction(&store, &reader);
}

fn assert_fused_mid_scan_eviction(store: &Bm25Store, reader: &Bm25Reader) {
    let body = vec!["alpha".to_string(), "zeta".to_string()];
    let title = vec!["alpha".to_string(), "delta".to_string()];
    let n = reader.doc_count();
    let (rf0, rf1) = (reader.field(0), reader.field(1));
    let (sf0, sf1) = (store.field(0), store.field(1));
    let oracle = two_fields(&sf0, &sf1, n, &body, &title);
    let full = bm25::top_k_fused_exhaustive(&oracle, 8, None);
    let raised = bm25::floor_seed(full[1].score as f32);
    assert!(f64::from(raised) > full[2].score);

    let offsets = AtomicUsize::new(0);
    let (s0, s1) = (SpyIndex(&rf0, &offsets), SpyIndex(&rf1, &offsets));
    let spy_q = two_fields(&s0, &s1, n, &body, &title);
    let mut hook = |polled: Option<f32>| polled.is_some().then_some(raised);
    let got = bm25::top_k_fused(&spy_q, TopK::new(8).live(Some(&mut hook)));
    let want = bm25::top_k_fused_exhaustive(&oracle, TopK::new(8).floor(f64::from(raised)), None);
    assert_eq!((got.len(), offsets.load(Ordering::Relaxed)), (2, 8));
    assert_eq!(sig_fused(&got), sig_fused(&want));
}

#[test]
fn mid_scan_cancel_and_unreachable_floors_do_zero_offset_reads() {
    let dir = TempDir::new("cancel_zero");
    let store = build_store(600, &[520]);
    let path = dir.0.join("shard.bm25");
    store.save(&path).unwrap();
    let reader = Bm25Reader::open(&path).unwrap();
    let body = vec!["alpha".to_string(), "zeta".to_string()];
    let title = vec!["alpha".to_string(), "delta".to_string()];
    let n = reader.doc_count();
    let stats = stats_for(&reader, n, &body);
    let best = bm25::top_k_exhaustive(&store, &body, &stats, P_BODY, 1)[0].score as f32;

    for ceiling in [f32::INFINITY, best + 25.0] {
        let offsets = AtomicUsize::new(0);
        let spy = SpyIndex(&reader, &offsets);
        let (mut polls, mut stop_at) = (0usize, None);
        let mut hook = |polled: Option<f32>| {
            polls += 1;
            polled.map(|_| {
                stop_at.get_or_insert(polls);
                ceiling
            })
        };
        let req = TopK::new(8).live(Some(&mut hook));
        let flat = bm25::top_k(&spy, &body, &stats, P_BODY, req);
        assert!(stop_at.is_some() && flat.is_empty());
        if ceiling.is_infinite() {
            assert_eq!(Some(polls), stop_at);
        }
        let (rf0, rf1) = (reader.field(0), reader.field(1));
        let (s0, s1) = (SpyIndex(&rf0, &offsets), SpyIndex(&rf1, &offsets));
        let fields = two_fields(&s0, &s1, n, &body, &title);
        let mut fhook = |polled: Option<f32>| polled.is_some().then_some(ceiling);
        let fused = bm25::top_k_fused(&fields, TopK::new(8).live(Some(&mut fhook)));
        assert!(fused.is_empty() && offsets.load(Ordering::Relaxed) == 0);
    }
}

#[test]
fn pruned_repeated_terms_match_exhaustive_and_skip_offsets_when_disabled() {
    let dir = TempDir::new("repeated");
    let store = build_store(320, &[280, 300]);
    let path = dir.0.join("shard.bm25");
    store.save(&path).unwrap();
    let reader = Bm25Reader::open(&path).unwrap();
    let body = vec!["alpha".into(), "zeta".into(), "alpha".into()];
    let title = vec!["delta".into(), "alpha".into()];
    let n = reader.doc_count();
    let stats = stats_for(&reader, n, &body);

    for include in [false, true] {
        let offsets = AtomicUsize::new(0);
        let spy = SpyIndex(&reader, &offsets);
        let req = || TopK::new(5).include_offsets(include);
        let got = bm25::top_k(&spy, &body, &stats, P_BODY, req());
        let want = bm25::top_k_exhaustive(&store, &body, &stats, P_BODY, req());
        assert_eq!(sig_flat(&got), sig_flat(&want));
        let reads: usize = got.iter().map(|d| d.term_offsets.len()).sum();
        assert_eq!(
            (offsets.load(Ordering::Relaxed), reads == 0),
            (reads, !include)
        );

        offsets.store(0, Ordering::Relaxed);
        let (rf0, rf1, sf0, sf1) = (
            reader.field(0),
            reader.field(1),
            store.field(0),
            store.field(1),
        );
        let (s0, s1) = (SpyIndex(&rf0, &offsets), SpyIndex(&rf1, &offsets));
        let spy_q = two_fields(&s0, &s1, n, &body, &title);
        let raw_q = two_fields(&sf0, &sf1, n, &body, &title);
        let got_f = bm25::top_k_fused(&spy_q, req());
        let want_f = bm25::top_k_fused_exhaustive(&raw_q, req(), None);
        assert_eq!(sig_fused(&got_f), sig_fused(&want_f));
        let reads_f: usize = got_f.iter().map(|d| d.term_offsets.len()).sum();
        assert_eq!(offsets.load(Ordering::Relaxed), reads_f);
    }
}

fn sealed_node(
    dir: &Path,
    name: &str,
    offset: u64,
    store: &Bm25Store,
) -> (SegmentCatalog, Arc<NodeServiceImpl>) {
    let (idx, bm25, live) = (
        dir.join(format!("{name}.tv")),
        dir.join(format!("{name}.bm25")),
        dir.join(format!("{name}.live")),
    );
    store.save(&bm25).unwrap();
    LiveDocs::default()
        .write(&live, u64::from(store.next_doc_id()))
        .unwrap();
    let catalog = SegmentCatalog::open(segments_root(&idx)).unwrap();
    catalog
        .append(SegmentSource {
            multi_res_path: None,
            segment_id: "seg-0",
            generation: 1,
            base_label: 0,
            backend_kind: "",
            vector_path: None,
            exact_vector_path: None,
            bm25_path: &bm25,
            live_docs_path: &live,
            partition_column: None,
            parents_colocated: false,
        })
        .unwrap();
    let tail = Bm25Store::with_text_fields(&["body", "title"]).with_sentences(&["body"]);
    let shard = Bm25Shard::Segmented(SegmentedShard::open(segments_root(&idx), tail).unwrap());
    let cfg = NodeConfig {
        slot_offset: offset,
        bm25_fields: vec!["body".into(), "title".into()],
        sentence_fields: vec!["body".into()],
        ..Default::default()
    };
    (
        catalog,
        Arc::new(NodeServiceImpl::new(None, cfg).with_bm25(Some(shard))),
    )
}

#[tokio::test]
async fn segment_set_hybrid_legs_and_bm25_query_routes_preserve_contracts() {
    let dir = TempDir::new("routes");
    let strong_store = build_store(260, &[240, 250]);
    let (catalog, strong) = sealed_node(&dir.0, "strong", 100, &strong_store);
    let terms = vec!["alpha".to_string(), "zeta".to_string()];
    let seg_hits = catalog.snapshot().search_bm25(&terms, P_BODY, 4).unwrap();
    assert_eq!((seg_hits[0].doc_id, seg_hits[1].doc_id), (240, 250));

    let stats = stats_for(&strong_store, strong_store.doc_count(), &terms);
    let legs_req = ShardLegsRequest {
        k: 4,
        terms: terms.clone(),
        global_doc_count: stats.doc_count,
        global_total_doc_length: stats.total_doc_length,
        global_doc_frequencies: stats.dfs.clone(),
        ..Default::default()
    };
    let legs = NodeService::shard_legs(strong.as_ref(), Request::new(legs_req))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(legs.bm25_hits[0].doc_id, 340);
    assert_eq!(
        legs.bm25_hits[0].score.to_bits(),
        seg_hits[0].score.to_bits()
    );

    let hyb_req = HybridShardRequest {
        k: 4,
        terms: terms.clone(),
        global_doc_count: stats.doc_count,
        global_total_doc_length: stats.total_doc_length,
        global_doc_frequencies: stats.dfs.clone(),
        ..Default::default()
    };
    let hybrid = NodeService::hybrid_shard(strong.as_ref(), Request::new(hyb_req))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(hybrid.hits[0].doc_id, 340);

    let (_, weak) = sealed_node(&dir.0, "weak", 1_000, &build_store(260, &[]));
    assert_query_and_stream_contracts(weak, strong, &terms, &stats).await;
}

async fn assert_query_and_stream_contracts(
    weak: Arc<NodeServiceImpl>,
    strong: Arc<NodeServiceImpl>,
    terms: &[String],
    stats: &CorpusStats,
) {
    let base = Bm25QueryRequest {
        k: 3,
        terms: terms.to_vec(),
        global_doc_count: stats.doc_count,
        global_total_doc_length: stats.total_doc_length,
        global_doc_frequencies: stats.dfs.clone(),
        ..Default::default()
    };
    let bad = NodeService::bm25_query(
        strong.as_ref(),
        Request::new(Bm25QueryRequest {
            highlight: Some(HighlightSpec {
                max_chars: 8,
                ..Default::default()
            }),
            ..base.clone()
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(bad.code(), Code::InvalidArgument);

    let plain = NodeService::bm25_query(strong.as_ref(), Request::new(base.clone()))
        .await
        .unwrap()
        .into_inner();
    let hl_spec = HighlightSpec {
        mode: HighlightMode::Sentence as i32,
        ..Default::default()
    };
    let hl = NodeService::bm25_query(
        strong.as_ref(),
        Request::new(Bm25QueryRequest {
            highlight: Some(hl_spec),
            ..base
        }),
    )
    .await
    .unwrap()
    .into_inner();
    assert!(plain.hits[0].snippets.is_empty() && plain.hits[0].terms == hl.hits[0].terms);
    assert!(hl.hits[0]
        .snippets
        .iter()
        .any(|s| s.text.contains("Zeta ruling")));

    let coord = CoordinatorServiceImpl::with_local_nodes(vec![weak, strong])
        .with_bm25(Some(NATIVE_ANALYSIS_BACKEND.into()), P_BODY)
        .with_bm25_stream(true);
    let streamed = SearchService::bm25_search(
        &coord,
        Request::new(Bm25SearchRequest {
            text: "alpha zeta".into(),
            k: 2,
            analysis: Some(body_spec()),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .into_inner();
    let ids: Vec<u64> = streamed.hits.iter().map(|h| h.doc_id).collect();
    assert_eq!(ids, vec![340, 350]);
}
