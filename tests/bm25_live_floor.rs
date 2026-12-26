//! The live-floor scorer contract (`docs/block-max.md`, the bidi relay):
//! `top_k_pruned_chained_filtered_stats_live` with a hook is the seeded-
//! floor contract delivered mid-scan. A hook that never raises must be
//! bit-identical to the plain pruned scorer; a hook that raises to an
//! emission-safe seed at the first poll must be bit-identical to seeding
//! the same value up front; and the k-th bests offered for publication
//! must be monotone and never exceed the true k-th best's seed.

use std::path::PathBuf;

use pipestream_search::bm25::{self, Bm25Params, CorpusStats, PruneStats, ScoredDoc};
use pipestream_search::postings::{AnalyzedDoc, Bm25Index, Bm25Reader, Bm25Store, DocTerms};

/// Hand-rolled deterministic RNG (LCG, same style as the unit tests).
struct Lcg(u64);

impl Lcg {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9E3779B97F4A7C15))
    }
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn test_dir(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target/tmp")
        .join(format!("live_floor_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A random corpus big enough that common terms span multiple 128-
/// posting skip blocks, so raises actually have blocks to skip.
fn build_store(rng: &mut Lcg, n_docs: u64, vocab: &[String]) -> Bm25Store {
    let mut store = Bm25Store::new();
    let mut id = 0u32;
    for _ in 0..n_docs {
        id += 1 + rng.below(3) as u32;
        let mut terms: DocTerms = Vec::new();
        let mut length = 0;
        for term in vocab {
            if rng.below(3) != 0 {
                continue;
            }
            let tf = 1 + rng.below(4) as u32;
            length += tf;
            terms.push((term.clone(), tf, Vec::new()));
        }
        store.add_document(id, format!("doc {id}"), AnalyzedDoc::body(terms, length));
    }
    store
}

fn sig(hits: &[ScoredDoc]) -> Vec<(u32, u64)> {
    hits.iter().map(|h| (h.doc_id, h.score.to_bits())).collect()
}

#[allow(clippy::too_many_arguments)]
fn run_live(
    reader: &Bm25Reader,
    terms: &[String],
    stats: &CorpusStats,
    params: Bm25Params,
    k: usize,
    floor: f64,
    hook: &mut dyn FnMut(Option<f32>) -> Option<f32>,
) -> Vec<ScoredDoc> {
    let mut prune = PruneStats::default();
    bm25::top_k(
        reader,
        terms,
        stats,
        params,
        bm25::TopK::new(k)
            .floor(floor)
            .prune_stats(&mut prune)
            .live(Some(hook)),
    )
}

fn assert_seeded_live_hooks(
    reader: &Bm25Reader,
    terms: &[String],
    stats: &CorpusStats,
    params: Bm25Params,
    k: usize,
    reference: &[ScoredDoc],
) {
    let seed = bm25::floor_seed(reference[k - 1].score as f32);
    let q = bm25::TopK::new(k).floor(f64::from(seed));
    let seeded = bm25::top_k(reader, terms, stats, params, q);
    let mut eager = |_seed: Option<f32>| Some(seed);
    let eager_live = run_live(
        reader,
        terms,
        stats,
        params,
        k,
        f64::NEG_INFINITY,
        &mut eager,
    );
    assert_eq!(
        sig(&seeded),
        sig(&eager_live),
        "eager hook ({terms:?}, k={k})"
    );
    assert_eq!(
        sig(reference),
        sig(&eager_live),
        "emission-safe seed ({terms:?}, k={k})"
    );
    let mut late = |polled: Option<f32>| polled.is_some().then_some(seed);
    let late_live = run_live(
        reader,
        terms,
        stats,
        params,
        k,
        f64::NEG_INFINITY,
        &mut late,
    );
    assert_eq!(
        sig(reference),
        sig(&late_live),
        "late hook ({terms:?}, k={k})"
    );
}

fn assert_live_floor_for_k(
    reader: &Bm25Reader,
    terms: &[String],
    stats: &CorpusStats,
    params: Bm25Params,
    k: usize,
) {
    let reference = bm25::top_k(reader, terms, stats, params, k);
    let mut offered: Vec<f32> = Vec::new();
    let mut silent = |seed: Option<f32>| {
        if let Some(s) = seed {
            offered.push(s);
        }
        None
    };
    let live = run_live(
        reader,
        terms,
        stats,
        params,
        k,
        f64::NEG_INFINITY,
        &mut silent,
    );
    assert_eq!(
        sig(&reference),
        sig(&live),
        "silent hook ({terms:?}, k={k})"
    );
    assert!(
        offered.windows(2).all(|w| w[0] <= w[1]),
        "offered seeds must be monotone ({terms:?}, k={k})"
    );
    if reference.len() < k {
        return;
    }
    let seed = bm25::floor_seed(reference[k - 1].score as f32);
    assert!(
        offered.iter().all(|&s| s <= seed),
        "an offered seed exceeded the true k-th best's seed ({terms:?}, k={k})"
    );
    assert_seeded_live_hooks(reader, terms, stats, params, k, &reference);
}

/// The contract corpus, saved and reopened so its terms have a block-max
/// surface, with the scratch directory that holds it.
fn open_reader(name: &str) -> (PathBuf, Bm25Reader) {
    let dir = test_dir(name);
    let vocab: Vec<String> = (0..10).map(|i| format!("t{i}")).collect();
    let mut rng = Lcg::new(0xF10_0D5);
    let store = build_store(&mut rng, 3000, &vocab);
    let path = dir.join("shard.bm25");
    store.save(&path).unwrap();
    let reader = Bm25Reader::open(&path).unwrap();
    assert!(reader.has_impacts("t0"), "no block-max surface, no test");
    (dir, reader)
}

fn stats_for(reader: &Bm25Reader, terms: &[String]) -> CorpusStats {
    CorpusStats {
        doc_count: Bm25Index::doc_count(reader),
        total_doc_length: reader.total_doc_length(),
        dfs: terms.iter().map(|t| Bm25Index::df(reader, t)).collect(),
    }
}

#[test]
fn live_floor_matches_the_seeded_contract_exactly() {
    let (dir, reader) = open_reader("contract");
    let params = Bm25Params::default();
    let queries: Vec<Vec<String>> = vec![
        vec!["t0".into()],
        vec!["t1".into(), "t3".into()],
        vec!["t0".into(), "t5".into(), "t6".into(), "t9".into()],
    ];
    for terms in &queries {
        let stats = stats_for(&reader, terms);
        for k in [1usize, 10, 100] {
            assert_live_floor_for_k(&reader, terms, &stats, params, k);
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// An infinite floor, which is what a stopped stream's hook answers, ends the
/// scan at the poll that returns it: the hook is not polled again, and a
/// scan polls before the first document it scores.
#[test]
fn an_infinite_floor_from_the_hook_ends_the_scan_at_that_poll() {
    let (dir, reader) = open_reader("stop");
    let terms = vec!["t0".to_string()];
    let stats = stats_for(&reader, &terms);
    let polls_and_hits = |stop_at: usize| {
        let mut polls = 0usize;
        let mut hook = |_seed: Option<f32>| {
            polls += 1;
            (polls >= stop_at).then_some(f32::INFINITY)
        };
        let params = Bm25Params::default();
        let floor = f64::NEG_INFINITY;
        let hits = run_live(&reader, &terms, &stats, params, 10, floor, &mut hook);
        (polls, hits.len())
    };
    let (full, _) = polls_and_hits(usize::MAX);
    assert!(full > 8, "the unstopped scan polls past the stop: {full}");
    assert_eq!(polls_and_hits(1), (1, 0), "stopped before any score");
    assert_eq!(polls_and_hits(8).0, 8, "no poll follows the stop");
    let _ = std::fs::remove_dir_all(&dir);
}

/// The rows a scan offers as candidates: each was among its shard's best `k`
/// when it was offered, and the final best `k` are among them.
#[test]
fn a_scan_offers_only_rows_of_its_own_running_best() {
    let (dir, reader) = open_reader("offers");
    let terms: Vec<String> = vec!["t0".into(), "t5".into()];
    let stats = stats_for(&reader, &terms);
    for (k, block_max) in [(10usize, true), (100, true), (10, false)] {
        let mut offered: Vec<(u32, f32)> = Vec::new();
        let mut sink = |doc, score| offered.push((doc, score));
        let request = bm25::TopK::new(k)
            .block_max(block_max)
            .candidate(Some(&mut sink));
        let hits = bm25::top_k(&reader, &terms, &stats, Bm25Params::default(), request);
        assert_eq!(hits.len(), k);
        for hit in &hits {
            assert!(offered.contains(&(hit.doc_id, hit.score as f32)));
        }
        let better = |a: &(u32, f32), b: &(u32, f32)| a.1 > b.1 || (a.1 == b.1 && a.0 < b.0);
        for (at, row) in offered.iter().enumerate() {
            let ahead = offered[..at].iter().filter(|held| better(held, row));
            assert!(ahead.count() < k, "offer {at} was out of its own best {k}");
        }
        if !block_max {
            assert_eq!(offered.len(), k, "an exhaustive scan offers its answer");
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A floor that arrives after the last document was scored still shortens
/// the answer: it ends at the first hit under the floor.
#[test]
fn a_floor_that_arrives_after_the_scan_cuts_the_answer() {
    use std::cell::Cell;
    struct Finished<'a>(&'a Cell<bool>);
    impl bm25::CandidateSink for Finished<'_> {
        fn offer(&mut self, _: u32, _: f32) {}
        fn finish(&mut self) {
            self.0.set(true);
        }
    }
    let (dir, reader) = open_reader("late");
    let terms: Vec<String> = vec!["t0".into(), "t5".into()];
    let stats = stats_for(&reader, &terms);
    let params = Bm25Params::default();
    let whole = bm25::top_k(&reader, &terms, &stats, params, 100);
    let floor = bm25::floor_seed(whole[29].score as f32);
    let kept = |hits: &[ScoredDoc]| {
        let over = hits.iter().filter(|hit| hit.score >= f64::from(floor));
        over.count()
    };
    assert!(kept(&whole) >= 30 && kept(&whole) < 100);
    for block_max in [true, false] {
        let scanned = Cell::new(false);
        let mut sink = Finished(&scanned);
        let mut hook = |_seed: Option<f32>| scanned.get().then_some(floor);
        let request = bm25::TopK::new(100)
            .block_max(block_max)
            .live(Some(&mut hook))
            .candidate(Some(&mut sink));
        let cut = bm25::top_k(&reader, &terms, &stats, params, request);
        assert_eq!(sig(&cut), sig(&whole[..kept(&whole)]));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A minimum score is inclusive. A caller takes it from an answer, whose
/// scores are rounded to `f32`, so the hit it came from is kept whichever way
/// its score was rounded, and also when the floor arrives during the scan.
#[test]
fn a_hit_that_scores_exactly_the_floor_is_kept() {
    let (dir, reader) = open_reader("exact");
    let terms: Vec<String> = vec!["t0".into(), "t5".into()];
    let stats = stats_for(&reader, &terms);
    let params = Bm25Params::default();
    let whole = bm25::top_k(&reader, &terms, &stats, params, 100);
    let mut rounded = [false; 2];
    for hit in &whole {
        let floor = hit.score as f32;
        rounded[usize::from(f64::from(floor) > hit.score)] = true;
        let kept: Vec<_> = whole.iter().filter(|h| h.score as f32 >= floor).collect();
        let expected: Vec<_> = kept.iter().map(|h| h.doc_id).collect();
        let ids = |hits: Vec<ScoredDoc>| hits.iter().map(|h| h.doc_id).collect::<Vec<_>>();
        for block_max in [true, false] {
            let seeded = bm25::TopK::new(100)
                .floor(bm25::inclusive_floor(floor))
                .block_max(block_max);
            let hits = bm25::top_k(&reader, &terms, &stats, params, seeded);
            assert_eq!(ids(hits), expected, "floor {floor}, block-max {block_max}");
        }
        for poll in 1..=2 {
            let mut polls = 0;
            let mut hook = |_: Option<f32>| {
                polls += 1;
                (polls >= poll).then_some(floor)
            };
            let none = f64::NEG_INFINITY;
            let hits = run_live(&reader, &terms, &stats, params, 100, none, &mut hook);
            assert_eq!(ids(hits), expected, "floor {floor} at poll {poll}");
        }
    }
    assert_eq!(rounded, [true; 2], "scores were rounded both ways");
    let _ = std::fs::remove_dir_all(&dir);
}
