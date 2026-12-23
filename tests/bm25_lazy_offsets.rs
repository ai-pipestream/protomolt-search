//! Lazy occurrence-offset decoding and bitwise parity for exhaustive BM25 scorers.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use pipestream_search::bm25::{
    self, Bm25Params, ChainCtx, CorpusStats, FieldQuery, FilterCtx, FusedDoc, FusedTermOffset,
    Phrase, ScoredDoc, TopK,
};
use pipestream_search::filter::DocFilter;
use pipestream_search::postings::{
    AnalyzedDoc, AnalyzedField, Bm25Index, Bm25Store, DocLineage, PostingCallback,
};
use pipestream_search::scorefn::{ColumnRef, NumericRead, ScoreChain, Stage, StageOp};

const P_DEF: Bm25Params = Bm25Params { k1: 1.2, b: 0.75 };
const P_ALT: Bm25Params = Bm25Params { k1: 0.9, b: 0.45 };

/// Atomic invocation counters: `[for_each_posting, for_each_doc_tf, posting_offsets]`.
#[derive(Default)]
struct SpyCounters([AtomicUsize; 3]);

impl SpyCounters {
    fn reset(&self) {
        for counter in &self.0 {
            counter.store(0, Ordering::Relaxed);
        }
    }
    fn counts(&self) -> [usize; 3] {
        self.0.each_ref().map(|c| c.load(Ordering::Relaxed))
    }
}

/// `Bm25Index` spy wrapper around `Bm25Store` (or its field views).
struct SpyIndex<'a> {
    inner: &'a dyn Bm25Index,
    c: &'a SpyCounters,
}

impl Bm25Index for SpyIndex<'_> {
    fn doc_count(&self) -> u64 {
        self.inner.doc_count()
    }
    fn total_doc_length(&self) -> u64 {
        self.inner.total_doc_length()
    }
    fn doc_length(&self, doc_id: u32) -> u32 {
        self.inner.doc_length(doc_id)
    }
    fn df(&self, term: &str) -> u32 {
        self.inner.df(term)
    }
    fn for_each_posting(&self, term: &str, f: &mut PostingCallback<'_>) {
        self.c.0[0].fetch_add(1, Ordering::Relaxed);
        self.inner.for_each_posting(term, f);
    }
    fn for_each_doc_tf(&self, term: &str, f: &mut dyn FnMut(u32, u32)) {
        self.c.0[1].fetch_add(1, Ordering::Relaxed);
        self.inner.for_each_doc_tf(term, f);
    }
    fn posting_offsets(&self, term: &str, doc_id: u32) -> Vec<(u32, u32)> {
        self.c.0[2].fetch_add(1, Ordering::Relaxed);
        self.inner.posting_offsets(term, doc_id)
    }
    fn text(&self, doc_id: u32) -> Option<String> {
        self.inner.text(doc_id)
    }
    fn lineage(&self, doc_id: u32) -> Option<DocLineage> {
        self.inner.lineage(doc_id)
    }
    fn expand_prefix(&self, prefix: &str, cap: usize) -> Result<Vec<String>, usize> {
        self.inner.expand_prefix(prefix, cap)
    }
    fn suggest_prefix(&self, prefix: &str, max_scan: usize) -> Result<Vec<(String, u32)>, usize> {
        self.inner.suggest_prefix(prefix, max_scan)
    }
    fn prefix_terms(&self, prefix: &str) -> Box<dyn Iterator<Item = String> + '_> {
        self.inner.prefix_terms(prefix)
    }
}

struct NumericColumn(Vec<f64>);

impl NumericRead for NumericColumn {
    fn value(&self, _: usize, doc_id: u32) -> Option<f64> {
        self.0.get(doc_id as usize).copied()
    }
    fn map_value(&self, _: usize, _: u32, _: u32) -> Option<f64> {
        None
    }
    fn map_int_value(&self, _: usize, _: u32, _: u32) -> Option<i64> {
        None
    }
    fn map_uint_value(&self, _: usize, _: u32, _: u32) -> Option<u64> {
        None
    }
    fn int_value(&self, _: usize, _: u32) -> Option<i64> {
        None
    }
    fn uint_value(&self, _: usize, _: u32) -> Option<u64> {
        None
    }
    fn geo_value(&self, _: usize, _: u32) -> Option<(f64, f64)> {
        None
    }
    fn facet_ord(&self, _: usize, _: u32) -> Option<u32> {
        None
    }
    fn map_facet_value_ord(&self, _: usize, _: u32, _: u32) -> Option<u32> {
        None
    }
}

#[derive(Clone, Copy)]
struct Spec<'a> {
    k: usize,
    floor: f64,
    offsets: bool,
    filter: FilterCtx<'a>,
    chain: ChainCtx<'a>,
    phrase: Option<Phrase<'a>>,
}

impl<'a> Spec<'a> {
    fn new(k: usize, offsets: bool) -> Self {
        Self {
            k,
            floor: f64::NEG_INFINITY,
            offsets,
            filter: None,
            chain: None,
            phrase: None,
        }
    }
    fn phrase(mut self, phrase: Option<Phrase<'a>>) -> Self {
        self.phrase = phrase;
        self
    }
    fn gated(mut self, floor: f64, filter: FilterCtx<'a>, chain: ChainCtx<'a>) -> Self {
        self.floor = floor;
        self.filter = filter;
        self.chain = chain;
        self
    }
    fn request(self) -> TopK<'a> {
        TopK::new(self.k)
            .floor(self.floor)
            .filter(self.filter)
            .chain(self.chain)
            .include_offsets(self.offsets)
    }
}

/// Independent eager reference scorer walking `for_each_posting` directly.
fn eager_reference(fields: &[FieldQuery<'_>], spec: Spec<'_>) -> Vec<FusedDoc> {
    type Entry = (f64, Option<f64>, Vec<FusedTermOffset>);
    let mut scores: HashMap<u32, Entry> = HashMap::new();
    for (fi, fq) in fields.iter().enumerate() {
        let group = spec.phrase.filter(|p| p.field == fi);
        let avgdl = fq.stats.avgdl();
        for (ti, term) in fq.terms.iter().enumerate() {
            if fq.stats.dfs[ti] == 0 {
                continue;
            }
            let scale = fq.weight * bm25::idf(fq.stats.doc_count, fq.stats.dfs[ti]);
            fq.index.for_each_posting(term, &mut |doc_id, tf, offs| {
                let c = scale * bm25::tf_norm(fq.params, tf, fq.index.doc_length(doc_id), avgdl);
                let e = scores.entry(doc_id).or_default();
                match group {
                    Some(g) => e.1 = Some(e.1.unwrap_or(0.0).max(c * g.weights[ti])),
                    None => e.0 += c,
                }
                if spec.offsets {
                    e.2.push((fi, ti, offs.to_vec()));
                }
            });
        }
    }
    let mut docs: Vec<FusedDoc> = scores
        .into_iter()
        .filter(|&(doc, _)| spec.filter.is_none_or(|(f, cols)| f.passes(doc, cols)))
        .map(|(doc_id, (base, grp, term_offsets))| {
            let raw = spec.phrase.map_or(base, |_| base + grp.unwrap_or(0.0));
            let score = spec
                .chain
                .map_or(raw, |(c, cols)| c.eval(raw, doc_id, cols));
            FusedDoc {
                doc_id,
                score,
                term_offsets,
            }
        })
        .filter(|d| !spec.floor.is_finite() || d.score >= spec.floor)
        .collect();
    docs.sort_by(|a, b| {
        ((b.score as f32) + 0.0)
            .total_cmp(&((a.score as f32) + 0.0))
            .then(a.doc_id.cmp(&b.doc_id))
    });
    docs.truncate(spec.k);
    docs
}

fn assert_fused_eq(got: &[FusedDoc], want: &[FusedDoc]) {
    assert_eq!(got.len(), want.len());
    for (g, w) in got.iter().zip(want) {
        assert_eq!((g.doc_id, g.score.to_bits()), (w.doc_id, w.score.to_bits()));
        assert_eq!(g.term_offsets, w.term_offsets);
    }
}

fn assert_flat_eq(got: &[ScoredDoc], want: &[FusedDoc]) {
    assert_eq!(got.len(), want.len());
    for (g, w) in got.iter().zip(want) {
        assert_eq!((g.doc_id, g.score.to_bits()), (w.doc_id, w.score.to_bits()));
        let lhs = g.term_offsets.iter().map(|(t, o)| (0, *t, o));
        assert!(lhs.eq(w.term_offsets.iter().map(|(f, t, o)| (*f, *t, o))));
    }
}

fn phr(field: usize, weights: &[f64]) -> Phrase<'_> {
    Phrase { field, weights }
}

type TermRow = (String, u32, Vec<(u32, u32)>);

fn row(term: impl Into<String>, tf: u32, start: u32, end: u32) -> TermRow {
    (term.into(), tf, vec![(start, end)])
}

fn analyzed_field(terms: Vec<TermRow>) -> AnalyzedField {
    let length = terms.iter().map(|(_, tf, _)| *tf).sum::<u32>().max(1);
    AnalyzedField {
        terms,
        length,
        ..Default::default()
    }
}

fn build_corpus(n_docs: u32, wide_terms: usize) -> Bm25Store {
    let mut store = Bm25Store::with_text_fields(&["body", "title", "phrases"]);
    for d in 0..n_docs {
        let mut b = vec![
            ("law".into(), 1 + (d % 4), vec![(0, 3), (d + 4, d + 7)]),
            row("court", 1 + ((d / 2) % 3), 10, 15),
            row(format!("b{}", d % 7), 1, 20, 22),
        ];
        for i in (0..wide_terms).filter(|i| (d as usize + i).is_multiple_of(5)) {
            b.push(row(
                format!("wt{i}"),
                1 + ((d + i as u32) % 3),
                30 + i as u32 * 3,
                32 + i as u32 * 3,
            ));
        }
        let mut t = vec![
            row("law", 1 + (d % 2), 0, 3),
            row("statute", 1 + (d % 3), 4, 11),
        ];
        for i in (0..wide_terms.min(40)).filter(|i| (d as usize + i).is_multiple_of(7)) {
            t.push(row(
                format!("tt{i}"),
                1 + (d % 2),
                20 + i as u32 * 4,
                23 + i as u32 * 4,
            ));
        }
        let p = vec![
            row("$p:due-process", 1 + (d % 3), 0, 11),
            row("$p:court-order", 1 + ((d + 1) % 2), 12, 23),
        ];
        let fields = vec![analyzed_field(b), analyzed_field(t), analyzed_field(p)];
        store.add_document(
            d,
            format!("doc {d}"),
            AnalyzedDoc {
                fields,
                ..Default::default()
            },
        );
    }
    store
}

type LegDef<'a> = (&'a [String], Bm25Params, f64);

fn make_query<'a>(doc_count: u64, index: &'a dyn Bm25Index, leg: LegDef<'a>) -> FieldQuery<'a> {
    let (terms, params, weight) = leg;
    let dfs = terms.iter().map(|t| index.df(t)).collect();
    let stats = CorpusStats {
        doc_count,
        total_doc_length: index.total_doc_length(),
        dfs,
    };
    FieldQuery {
        index,
        terms,
        stats,
        params,
        weight,
    }
}

fn verify(store: &Bm25Store, legs: &[LegDef<'_>], spec: Spec<'_>) -> (Vec<FusedDoc>, [usize; 3]) {
    let n = store.doc_count();
    let views: Vec<_> = (0..legs.len()).map(|fi| store.field(fi)).collect();
    let c = SpyCounters::default();
    let spies: Vec<_> = views.iter().map(|v| SpyIndex { inner: v, c: &c }).collect();
    let raw: Vec<_> = views
        .iter()
        .zip(legs)
        .map(|(v, &l)| make_query(n, v, l))
        .collect();
    let spy_q: Vec<_> = spies
        .iter()
        .zip(legs)
        .map(|(s, &l)| make_query(n, s, l))
        .collect();

    if spec.phrase.is_none() {
        let ss = SpyIndex {
            inner: store,
            c: &c,
        };
        let q0 = &spy_q[0];
        let got = bm25::top_k_exhaustive(&ss, q0.terms, &q0.stats, q0.params, spec.request());
        let [walks, _, offs] = c.counts();
        let cap = usize::from(spec.offsets) * spec.k * q0.terms.len();
        assert!(walks == 0 && offs <= cap);
        assert_flat_eq(&got, &eager_reference(&raw[..1], spec));
    }
    let mut fspec = spec;
    fspec.chain = None;
    c.reset();
    let got = bm25::top_k_fused_exhaustive(&spy_q, fspec.request(), fspec.phrase);
    let snap = c.counts();
    let pairs: usize = spy_q.iter().map(|q| q.terms.len()).sum();
    assert!(snap[0] == 0 && snap[2] <= usize::from(spec.offsets) * spec.k * pairs);
    assert_fused_eq(&got, &eager_reference(&raw, fspec));
    (got, snap)
}

#[test]
fn spy_verifies_lazy_offset_decodes_on_flat_and_fused_exhaustive() {
    let store = build_corpus(200, 0);
    let body: [String; 3] = ["law".into(), "court".into(), "absent".into()];
    let title: [String; 2] = ["statute".into(), "law".into()];
    let phrases: [String; 2] = ["$p:due-process".into(), "$p:court-order".into()];
    let legs = [
        (&body[..], P_DEF, 1.0),
        (&title[..], P_ALT, 1.8),
        (&phrases[..], P_DEF, 1.3),
    ];

    for phrase in [None, Some(phr(2, &[2.5, 1.1]))] {
        let (hits, [walks, doc_tf, offs]) =
            verify(&store, &legs, Spec::new(5, true).phrase(phrase));
        assert_eq!((hits.len(), walks, doc_tf), (5, 0, 6));
        assert!(offs > 0 && offs <= 30);

        let (plain, snap) = verify(&store, &legs, Spec::new(5, false).phrase(phrase));
        assert!(plain.iter().all(|h| h.term_offsets.is_empty()));
        assert_eq!(snap, [0, 6, 0]);
    }
}

#[test]
fn repeated_terms_and_phrase_groups_preserve_bitwise_parity_and_order() {
    let store = build_corpus(90, 0);
    let body: [String; 4] = ["law".into(), "court".into(), "law".into(), "b3".into()];
    let title: [String; 3] = ["law".into(), "statute".into(), "law".into()];
    let phrases: [String; 2] = ["$p:due-process".into(), "$p:court-order".into()];
    let legs = [
        (&body[..], P_DEF, 1.0),
        (&title[..], P_ALT, 2.25),
        (&phrases[..], P_DEF, 0.85),
    ];

    for offsets in [true, false] {
        for phrase in [None, Some(phr(2, &[3.0, 1.4]))] {
            let (got, _) = verify(&store, &legs, Spec::new(12, offsets).phrase(phrase));
            if offsets {
                assert!(got[0]
                    .term_offsets
                    .windows(2)
                    .all(|w| (w[0].0, w[0].1) < (w[1].0, w[1].1)));
            }
        }
    }
}

#[test]
fn filters_floors_wire_ties_and_depth_boundaries_match_reference() {
    let store = build_corpus(64, 0);
    let doc_filter = DocFilter {
        deleted: Some(Arc::new(vec![0x5555_5555_5555_5555u64])),
        ..Default::default()
    };
    let cols = NumericColumn((0..64).map(|d| (d as f64) * 1e-13).collect());
    let stage = Stage {
        op: StageOp::AddLinear { weight: 1.0 },
        column: Some(ColumnRef::Numeric(0)),
        min_max: (0.0, 63e-13),
    };
    let chain = ScoreChain {
        stages: vec![stage],
    };
    let (flt, ch): (FilterCtx<'_>, ChainCtx<'_>) =
        (Some((&doc_filter, &cols)), Some((&chain, &cols)));
    let (body, title): ([String; 2], [String; 1]) =
        (["law".into(), "b1".into()], ["statute".into()]);
    let legs = [(&body[..], P_DEF, 1.0), (&title[..], P_DEF, 1.4)];
    let (base, _) = verify(
        &store,
        &legs,
        Spec::new(64, false).gated(f64::NEG_INFINITY, flt, None),
    );
    assert_eq!(base.len(), 32);

    for floor in [
        f64::NEG_INFINITY,
        base[16].score,
        base[0].score,
        base[0].score + 5.0,
    ] {
        for k in [0usize, 4, base.len(), base.len() + 10] {
            verify(&store, &legs, Spec::new(k, true).gated(floor, flt, ch));
        }
    }
}

#[test]
fn wide_queries_above_64_terms_use_vec_membership_lazily_and_match_bitwise() {
    let store = build_corpus(150, 72);
    let mut body: Vec<String> = (0..72).map(|i| format!("wt{i}")).collect();
    body.push("wt0".into());
    let title: Vec<String> = (0..40).map(|i| format!("tt{i}")).collect();
    let legs = [(&body[..], P_DEF, 1.0), (&title[..], P_ALT, 1.5)];
    let weights: Vec<f64> = (0..title.len()).map(|i| 0.5 + (i as f64) * 0.1).collect();

    for offsets in [true, false] {
        for phrase in [None, Some(phr(1, &weights))] {
            verify(&store, &legs, Spec::new(6, offsets).phrase(phrase));
        }
    }
}
