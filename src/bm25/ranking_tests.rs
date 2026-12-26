//! Signed score ties and echoed live floors preserve exact lexical winners.

use super::HeapEntry;
use crate::bm25::{self, Bm25Params, CorpusStats, PruneStats, ScoredDoc, TopK};
use crate::postings::{AnalyzedDoc, Bm25Index, Bm25Reader, Bm25Store};
use crate::scorefn::{ColumnRef, NumericRead, ScoreChain, Stage, StageOp};
use std::collections::BinaryHeap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

struct Directory(PathBuf);

impl Directory {
    /// A directory no other fixture of this process or of another one
    /// has: the clock alone repeats between two tests on parallel threads.
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "bm25-signed-ranking-{}-{nonce}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).expect("remove signed-score fixture");
    }
}

struct Fixture {
    reader: Bm25Reader,
    stats: CorpusStats,
    terms: Vec<String>,
    chain: ScoreChain,
    _directory: Directory,
}

impl Fixture {
    fn new(scores: &[f64]) -> Self {
        let directory = Directory::new();
        let rows = scores.len() as u32;
        let base = bm25::idf(u64::from(rows), rows);
        let mut store = Bm25Store::new().with_columns(
            crate::postings::ColumnKind::Numeric,
            &["cancel_base", "score"],
        );
        for (doc, &score) in scores.iter().enumerate() {
            let doc = doc as u32;
            let analyzed = AnalyzedDoc::body(vec![("x".into(), 1, vec![(0, 1)])], 1);
            store.add_document(doc, "x".into(), analyzed);
            store.set_numeric(0, doc, -base);
            store.set_numeric(1, doc, score);
        }
        let path = directory.0.join("documents.bm25");
        store.save(&path).unwrap();
        let reader = Bm25Reader::open(&path).unwrap();
        assert!(
            reader.has_impacts("x"),
            "the regression must exercise pruning"
        );
        let chain = ScoreChain {
            stages: (0..2)
                .map(|column| Stage {
                    op: StageOp::AddLinear { weight: 1.0 },
                    column: Some(ColumnRef::Numeric(column)),
                    min_max: reader.numeric_min_max(column),
                })
                .collect(),
        };
        Self {
            reader,
            stats: CorpusStats {
                doc_count: u64::from(rows),
                total_doc_length: u64::from(rows),
                dfs: vec![rows],
            },
            terms: vec!["x".into()],
            chain,
            _directory: directory,
        }
    }

    fn pruned<'a>(&'a self, columns: &'a ReaderNumerics<'a>, request: TopK<'a>) -> Vec<ScoredDoc> {
        let request = request.chain(Some((&self.chain, columns)));
        bm25::top_k(
            &self.reader,
            &self.terms,
            &self.stats,
            Bm25Params::default(),
            request,
        )
    }

    fn exhaustive(&self, columns: &ReaderNumerics<'_>) -> Vec<ScoredDoc> {
        bm25::top_k(
            &self.reader,
            &self.terms,
            &self.stats,
            Bm25Params::default(),
            bm25::TopK::new(1)
                .chain(Some((&self.chain, columns)))
                .block_max(false),
        )
    }
}

struct ReaderNumerics<'a>(&'a Bm25Reader);

impl NumericRead for ReaderNumerics<'_> {
    fn value(&self, column: usize, doc: u32) -> Option<f64> {
        self.0.numeric_value(column, doc)
    }
    fn map_value(&self, column: usize, key: u32, doc: u32) -> Option<f64> {
        self.0.map_numeric_value(column, key, doc)
    }
    fn map_int_value(&self, column: usize, key: u32, doc: u32) -> Option<i64> {
        self.0.map_integer_value(column, key, doc)
    }
    fn map_uint_value(&self, column: usize, key: u32, doc: u32) -> Option<u64> {
        self.0.map_unsigned_integer_value(column, key, doc)
    }
    fn int_value(&self, column: usize, doc: u32) -> Option<i64> {
        self.0.integer_value(column, doc)
    }
    fn uint_value(&self, column: usize, doc: u32) -> Option<u64> {
        self.0.unsigned_integer_value(column, doc)
    }
    fn geo_value(&self, column: usize, doc: u32) -> Option<(f64, f64)> {
        self.0.geo_value(column, doc)
    }
    fn facet_ord(&self, column: usize, doc: u32) -> Option<u32> {
        self.0.facet_ord(column, doc)
    }
    fn map_facet_value_ord(&self, column: usize, key: u32, doc: u32) -> Option<u32> {
        self.0.map_facet_value_ord(column, key, doc)
    }
}

fn signature(hits: &[ScoredDoc]) -> Vec<(u32, u64)> {
    hits.iter()
        .map(|hit| (hit.doc_id, hit.score.to_bits()))
        .collect()
}

#[test]
fn echoed_negative_live_floor_keeps_later_better_negative_hit() {
    let fixture = Fixture::new(&[-5.0, -1.0, -2.0]);
    let columns = ReaderNumerics(&fixture.reader);
    let expected = fixture.exhaustive(&columns);
    assert_eq!(signature(&expected), [(1, (-1.0f64).to_bits())]);
    let mut offered = Vec::new();
    let mut echo = |seed: Option<f32>| {
        if let Some(seed) = seed {
            offered.push(seed);
        }
        seed
    };
    let mut stats = PruneStats::default();
    let request = TopK::new(1).prune_stats(&mut stats).live(Some(&mut echo));
    let actual = fixture.pruned(&columns, request);
    assert_eq!(signature(&actual), signature(&expected));
    assert_eq!(offered.first().copied(), Some((-5.0f32).next_down()));
    assert_eq!(offered.last().copied(), Some((-1.0f32).next_down()));
    assert!(offered.windows(2).all(|pair| pair[0] <= pair[1]));
    assert!(stats.blocks_total > 0);
}

/// The rows a scan offers, and the floor it last ruled rows out under.
struct Offered {
    rows: Vec<(u32, f32)>,
    floor: f32,
}

impl bm25::CandidateSink for Offered {
    fn offer(&mut self, doc: u32, score: f32) {
        self.rows.push((doc, score));
    }

    fn rule_out(&mut self, floor: f32) {
        assert!(!floor.is_nan());
        self.floor = self.floor.max(floor);
    }
}

/// The scan rules offered rows out by its own k-th best and by the floor of
/// the others, and never one of its answer: not a row that ties with either.
#[test]
fn a_scan_rules_out_no_row_of_its_answer() {
    // The last row is there for the scan to go on once it has its best four.
    let scores = [1.0, 7.0, 3.0, 7.0, 5.0, 2.0, 7.0, 6.0, 0.5];
    let fixture = Fixture::new(&scores);
    let columns = ReaderNumerics(&fixture.reader);
    for (others, floor, answer) in [
        (None, 6.0, vec![1, 3, 6, 7]),
        (Some(7.0_f32), 7.0, vec![1, 3, 6]),
        (
            Some(7.0_f32.next_down()),
            7.0_f32.next_down(),
            vec![1, 3, 6],
        ),
    ] {
        let mut offered = Offered {
            rows: Vec::new(),
            floor: f32::NEG_INFINITY,
        };
        let mut shared = |_: Option<f32>| others;
        let request = TopK::new(4)
            .live(Some(&mut shared))
            .candidate(Some(&mut offered));
        let mut hits: Vec<u32> = fixture
            .pruned(&columns, request)
            .iter()
            .map(|hit| hit.doc_id)
            .collect();
        hits.sort_unstable();
        assert_eq!(hits, answer);
        assert_eq!(offered.floor, floor);
        let left = offered
            .rows
            .iter()
            .filter(|(_, score)| *score >= offered.floor);
        let left: Vec<u32> = left.map(|(doc, _)| *doc).collect();
        assert_eq!(left, answer);
    }
}

#[test]
fn signed_zero_heap_and_pruning_bounds_use_the_same_tie() {
    let negative = HeapEntry {
        score: -0.0,
        doc_id: 0,
        matched: Box::new([0]),
    };
    let positive = HeapEntry {
        score: 0.0,
        doc_id: 1,
        matched: Box::new([0]),
    };
    let heap = BinaryHeap::from([negative, positive]);
    assert_eq!(
        heap.peek().unwrap().doc_id,
        1,
        "higher doc id is the worst tied survivor"
    );
    assert_eq!(
        super::compare((0, -0.0), (0, 0.0)),
        std::cmp::Ordering::Equal
    );
    for (bound, kth) in [(0.0, -0.0), (-0.0, 0.0)] {
        let cutoff = crate::bm25::pruned_scan::Cutoff {
            floor: f64::NEG_INFINITY,
            kth: Some(kth),
            chain: None,
        };
        assert!(
            cutoff.inert(bound),
            "a later equal-zero candidate cannot replace a lower id"
        );
    }
}

#[test]
fn mmap_signed_zero_scores_keep_the_lower_id_and_raw_score_bits() {
    let mut fixture = Fixture::new(&[-5.0, 1.0]);
    fixture.chain.stages.push(Stage {
        op: StageOp::MultExpDecay {
            origin: 1000.0,
            scale: 1.0,
        },
        column: Some(ColumnRef::Numeric(0)),
        min_max: fixture.reader.numeric_min_max(0),
    });
    let columns = ReaderNumerics(&fixture.reader);
    let base = bm25::idf(2, 2);
    assert_eq!(
        fixture.chain.eval(base, 0, &columns).to_bits(),
        (-0.0f64).to_bits()
    );
    assert_eq!(
        fixture.chain.eval(base, 1, &columns).to_bits(),
        0.0f64.to_bits()
    );
    let expected = fixture.exhaustive(&columns);
    assert_eq!(signature(&expected), [(0, (-0.0f64).to_bits())]);
    let mut emitted = Vec::new();
    let mut sink = |doc, score: f32| emitted.push((doc, score.to_bits()));
    let mut stats = PruneStats::default();
    let request = TopK::new(1)
        .prune_stats(&mut stats)
        .candidate(Some(&mut sink));
    let actual = fixture.pruned(&columns, request);
    assert_eq!(signature(&actual), signature(&expected));
    assert!(emitted.contains(&(0, (-0.0f32).to_bits())));
    assert!(stats.blocks_total > 0);
}

#[test]
fn sort_truncate_partitions_exact_winners_across_depths_and_wire_ties() {
    let mut empty: Vec<(u32, f64, u32)> = Vec::new();
    super::sort_truncate(&mut empty, 0);
    assert!(empty.is_empty());
    super::sort_truncate(&mut empty, 4);
    assert!(empty.is_empty());

    // Distinct doc ids covering normal scores, signed zeros, and sub-f32-ULP
    // f64 differences that tie on wire_score and break by ascending doc_id.
    let base = 1.0f64;
    let sub_ulp = 1.0f64 + 1e-12;
    assert_eq!(super::wire_score(base), super::wire_score(sub_ulp));
    let sample = vec![
        (7u32, 0.25, 70u32),
        (4, sub_ulp, 40),
        (2, base, 20),
        (5, 0.0, 50),
        (1, -0.0, 10),
        (9, 2.5, 90),
        (3, 2.5, 30),
        (6, -1.5, 60),
    ];
    let mut expected_all = sample.clone();
    expected_all.sort_by(|a, b| super::compare((a.0, a.1), (b.0, b.1)));

    for k in 0..=sample.len() + 3 {
        let mut actual = sample.clone();
        super::sort_truncate(&mut actual, k);
        let want = &expected_all[..k.min(expected_all.len())];
        assert_eq!(actual.len(), want.len(), "depth k={k}");
        for (got, exp) in actual.iter().zip(want) {
            assert_eq!(
                (got.0, got.1.to_bits(), got.2),
                (exp.0, exp.1.to_bits(), exp.2),
                "depth k={k}"
            );
        }
    }
}
