//! Scoring formula and single-field scorer checks.

use super::*;
use crate::postings::{AnalyzedDoc, Bm25Index, Bm25Store};

/// Hand-computed BM25 on a 3-doc corpus (N=3, avgdl=3):
/// doc0 "rust rust search", doc1 "rust vector vector", doc2 "search".
/// Query "rust": df=2.
#[test]
fn bm25_matches_hand_computed_values() {
    let mut store = Bm25Store::new();
    store.add_document(
        0,
        "a".to_string(),
        AnalyzedDoc::body(
            vec![("rust".into(), 2, vec![]), ("search".into(), 1, vec![])],
            3,
        ),
    );
    store.add_document(
        1,
        "b".to_string(),
        AnalyzedDoc::body(
            vec![("rust".into(), 1, vec![]), ("vector".into(), 2, vec![])],
            3,
        ),
    );
    store.add_document(
        2,
        "c".to_string(),
        AnalyzedDoc::body(vec![("search".into(), 1, vec![])], 3),
    );

    let params = Bm25Params::default();
    let stats = CorpusStats {
        doc_count: 3,
        total_doc_length: 9,
        dfs: vec![2],
    };
    let terms = vec!["rust".to_string()];
    let hits = top_k(&store, &terms, &stats, params, 10);
    assert_eq!(hits.len(), 2);

    // idf = ln(1 + (3 - 2 + 0.5)/(2 + 0.5)) = ln(1.6)
    let idf = (1.6f64).ln();
    let expect = |tf: f64, dl: f64| idf * tf * 2.2 / (tf + 1.2 * (0.25 + 0.75 * dl / 3.0));
    assert_eq!(hits[0].doc_id, 0);
    assert!((hits[0].score - expect(2.0, 3.0)).abs() < 1e-12);
    assert_eq!(hits[1].doc_id, 1);
    assert!((hits[1].score - expect(1.0, 3.0)).abs() < 1e-12);
    // tf saturation: doc0 (tf=2) beats doc1 (tf=1), sub-linearly.
    assert!(hits[0].score > hits[1].score);
    assert!(hits[0].score < 2.0 * hits[1].score);
}

#[test]
fn length_normalization_penalizes_long_docs() {
    let params = Bm25Params::default();
    let avgdl = 4.0;
    let short = tf_norm(params, 1, 2, avgdl);
    let long = tf_norm(params, 1, 8, avgdl);
    assert!(short > long);
    // b=0 disables length normalization.
    let no_norm = Bm25Params { k1: 1.2, b: 0.0 };
    assert_eq!(tf_norm(no_norm, 1, 2, avgdl), tf_norm(no_norm, 1, 8, avgdl));
}

#[test]
fn idf_is_positive_and_decreasing_in_df() {
    let a = idf(100, 1);
    let b = idf(100, 50);
    let c = idf(100, 100);
    assert!(a > b && b > c && c > 0.0);
}

/// `idf` and `tf_norm` against values worked out by hand from the
/// formulas, not from the code: the exhaustive oracles call these two, so
/// nothing else would notice a change to either.
#[test]
fn idf_and_tf_norm_match_hand_computed_values() {
    // idf = ln(1 + (N - df + 0.5) / (df + 0.5))
    // N=3, df=1: ln(1 + 2.5/1.5) = ln(8/3)
    assert!((idf(3, 1) - 0.980_829_253_011_726_2).abs() < 1e-15);
    // N=100, df=1: ln(1 + 99.5/1.5) = ln(202/3)
    assert!((idf(100, 1) - 4.209_655_408_733_095).abs() < 1e-14);
    // N=10, df=10: ln(1 + 0.5/10.5) = ln(22/21), small and still positive
    assert!((idf(10, 10) - 0.046_520_015_634_892_91).abs() < 1e-15);

    // tf_norm = tf*(k1+1) / (tf + k1*(1 - b + b*dl/avgdl))
    let p = Bm25Params { k1: 1.2, b: 0.75 };
    // tf=3, dl=10, avgdl=5: 6.6 / (3 + 1.2*1.75) = 6.6/5.1 = 22/17
    assert!((tf_norm(p, 3, 10, 5.0) - 22.0 / 17.0).abs() < 1e-15);
    // a document of average length with tf=1 scores exactly 1
    assert!((tf_norm(p, 1, 5, 5.0) - 1.0).abs() < 1e-15);
    // b=0 drops length: tf=2, k1=1.2: 4.4/3.2 = 1.375
    let flat = Bm25Params { k1: 1.2, b: 0.0 };
    assert!((tf_norm(flat, 2, 1000, 5.0) - 1.375).abs() < 1e-15);
    // k1=0 turns tf off: every matching document scores 1
    let binary = Bm25Params { k1: 0.0, b: 0.75 };
    assert_eq!(tf_norm(binary, 7, 3, 5.0), 1.0);
}

#[test]
fn merge_stats_sums_shares() {
    let merged = merge_stats(&[
        (10, 300, vec![2, 0, 5]),
        (5, 100, vec![1, 3, 0]),
        (0, 0, vec![0, 0, 0]),
    ]);
    assert_eq!(merged.doc_count, 15);
    assert_eq!(merged.total_doc_length, 400);
    assert_eq!(merged.dfs, vec![3, 3, 5]);
    assert!((merged.avgdl() - 400.0 / 15.0).abs() < 1e-12);
}

#[test]
fn empty_corpus_scores_nothing() {
    let store = Bm25Store::new();
    let stats = CorpusStats {
        doc_count: 0,
        total_doc_length: 0,
        dfs: vec![0],
    };
    let hits = top_k(
        &store,
        &["rust".to_string()],
        &stats,
        Bm25Params::default(),
        10,
    );
    assert!(hits.is_empty());
}

/// A single body field at weight 1.0 fuses to exactly the
/// single-field exhaustive scorer, bit for bit (`1.0 * x == x`).
#[test]
fn fused_single_field_matches_exhaustive_bitwise() {
    let mut store = Bm25Store::new();
    for i in 0..30u32 {
        let terms = vec![
            ("rust".to_string(), 1 + i % 3, vec![(i, i + 4)]),
            (format!("t{}", i % 5), 1, vec![(i + 6, i + 8)]),
        ];
        let length = terms.iter().map(|t| t.1).sum();
        store.add_document(i, format!("doc {i}"), AnalyzedDoc::body(terms, length));
    }
    let terms = vec!["rust".to_string(), "t2".to_string()];
    let stats = CorpusStats {
        doc_count: store.doc_count(),
        total_doc_length: store.total_doc_length(),
        dfs: terms.iter().map(|t| store.df(t)).collect(),
    };
    let params = Bm25Params { k1: 0.9, b: 0.4 };

    let want = top_k_exhaustive(&store, &terms, &stats, params, 10);
    let fused = top_k_fused_exhaustive(
        &[FieldQuery {
            index: &store,
            terms: &terms,
            stats: stats.clone(),
            params,
            weight: 1.0,
        }],
        10,
        None,
    );
    assert_eq!(fused.len(), want.len());
    for (f, w) in fused.iter().zip(&want) {
        assert_eq!(f.doc_id, w.doc_id);
        assert_eq!(f.score.to_bits(), w.score.to_bits(), "doc {}", w.doc_id);
        let mapped: Vec<FusedTermOffset> = w
            .term_offsets
            .iter()
            .map(|(ti, o)| (0, *ti, o.clone()))
            .collect();
        assert_eq!(f.term_offsets, mapped, "doc {}", w.doc_id);
    }
}

/// One numeric column per document, read by doc id; every other column
/// kind is absent.
struct Offsets(Vec<f64>);

impl crate::scorefn::NumericRead for Offsets {
    fn value(&self, _ni: usize, doc_id: u32) -> Option<f64> {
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

/// Two documents tie on the rounded wire score while their raw scores sit
/// on either side of the floor, and the lower id holds the raw score below
/// it. The oracle must drop that document before truncating to `k`, so
/// the survivor above the floor is returned rather than nothing.
#[test]
fn exhaustive_oracle_floors_before_truncating_a_wire_tie() {
    use crate::scorefn::{ColumnRef, ScoreChain, Stage, StageOp};
    let mut store = Bm25Store::new();
    for doc in 0..2 {
        let analyzed = AnalyzedDoc::body(vec![("x".into(), 1, vec![(0, 1)])], 1);
        store.add_document(doc, "x".into(), analyzed);
    }
    let stats = CorpusStats {
        doc_count: 2,
        total_doc_length: 2,
        dfs: vec![2],
    };
    let terms = vec!["x".to_string()];
    let columns = Offsets(vec![0.0, 1e-12]);
    let chain = ScoreChain {
        stages: vec![Stage {
            op: StageOp::AddLinear { weight: 1.0 },
            column: Some(ColumnRef::Numeric(0)),
            min_max: (0.0, 1e-12),
        }],
    };
    let ctx: ChainCtx = Some((&chain, &columns));
    let all = top_k_exhaustive(
        &store,
        &terms,
        &stats,
        Bm25Params::default(),
        TopK::new(2).chain(ctx),
    );
    let (low, high) = (all[0].score, all[1].score);
    assert_eq!((all[0].doc_id, all[1].doc_id), (0, 1));
    assert!(
        low < high && low as f32 == high as f32,
        "fixture must tie on the wire"
    );
    let request = TopK::new(1).chain(ctx).floor(high);
    let hits = top_k_exhaustive(&store, &terms, &stats, Bm25Params::default(), request);
    assert_eq!(hits.len(), 1);
    assert_eq!(
        (hits[0].doc_id, hits[0].score.to_bits()),
        (1, high.to_bits())
    );
}

#[test]
fn an_inclusive_floor_is_the_lowest_score_that_rounds_to_it() {
    let floors = [
        1.0f32,
        1.0f32.next_up(),
        3.650_882_7,
        -2.5,
        f32::MIN_POSITIVE,
        0.0,
        f32::MAX,
    ];
    for floor in floors {
        let lowest = inclusive_floor(floor);
        assert!(lowest as f32 >= floor, "{floor}");
        assert!((lowest.next_down() as f32) < floor, "{floor}");
    }
    for floor in [f32::INFINITY, f32::NEG_INFINITY] {
        assert_eq!(inclusive_floor(floor), f64::from(floor));
    }
    assert!(inclusive_floor(f32::NAN).is_nan());
}
