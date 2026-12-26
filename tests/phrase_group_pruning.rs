//! Block-max pruning with a phrase group: the pruned scorer answers exactly
//! what the exhaustive one does, and skips the documents it can.
//!
//! Every comparison is on document ids, score bits and term offsets, over
//! seeded random corpora. The group is tried as the last field, as
//! `PhraseSearch` sends it, and as the first, where the order of the sum
//! differs.

use pipestream_search::bm25::{
    top_k_fused, top_k_fused_exhaustive, top_k_fused_phrase, Bm25Params, CorpusStats, FieldQuery,
    FusedDoc, Phrase, PruneStats, TopK,
};
use pipestream_search::postings::{AnalyzedDoc, AnalyzedField, Bm25Index, Bm25Reader, Bm25Store};
use pipestream_search::scorefn::{ColumnRef, NumericRead, ScoreChain, Stage, StageOp};

#[path = "common/scratch.rs"]
mod scratch;
use scratch::{scratch_path, ScratchPath};

/// A seeded splitmix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number in `low..high`.
    fn within(&mut self, low: usize, high: usize) -> usize {
        low + (self.next() % (high - low) as u64) as usize
    }

    fn pick(&mut self, from: [f64; 4]) -> f64 {
        from[self.within(0, 4)]
    }
}

const FIELDS: [&str; 2] = ["body", "phrases"];

fn terms(prefix: &str, count: usize) -> Vec<String> {
    (0..count).map(|i| format!("{prefix}{i}")).collect()
}

/// A field holding each of `vocab` in `share` rows of a hundred.
fn random_field(rng: &mut Rng, vocab: &[String], share: usize) -> AnalyzedField {
    let mut held = Vec::new();
    for term in vocab {
        if rng.within(0, 100) < share {
            let tf = rng.within(1, 5) as u32;
            let offsets = (0..tf).map(|at| (at * 10, at * 10 + 4)).collect();
            held.push((term.clone(), tf, offsets));
        }
    }
    let length = held.iter().map(|(_, tf, _)| tf).sum();
    AnalyzedField {
        terms: held,
        length,
        ..Default::default()
    }
}

/// A saved two-field shard, which has impacts to prune by, beside the store
/// it was saved from, which has none.
struct Shard {
    store: Bm25Store,
    reader: Bm25Reader,
    _dir: ScratchPath,
}

impl Shard {
    fn random(rng: &mut Rng, name: &str, rows: u32, vocab: [&[String]; 2]) -> Self {
        let mut store = Bm25Store::with_text_fields(&FIELDS);
        for row in 0..rows {
            let fields = vec![
                random_field(rng, vocab[0], 40),
                random_field(rng, vocab[1], 15),
            ];
            let doc = AnalyzedDoc {
                fields,
                ..Default::default()
            };
            store.add_document(row, format!("doc {row}"), doc);
        }
        let path = scratch_path(name);
        store.save(&path).unwrap();
        let reader = Bm25Reader::open(&path).unwrap();
        Self {
            store,
            reader,
            _dir: path,
        }
    }

    fn stats(&self, field: usize, terms: &[String]) -> CorpusStats {
        CorpusStats {
            doc_count: self.store.doc_count(),
            total_doc_length: self.store.field(field).total_doc_length(),
            dfs: terms
                .iter()
                .map(|t| self.store.field(field).df(t))
                .collect(),
        }
    }
}

/// A field to score: which one, with what terms and weight.
type Leg<'a> = (usize, &'a [String], f64);

fn queries<'a>(
    shard: &Shard,
    legs: &[Leg<'a>],
    views: &[&'a dyn Bm25Index],
) -> Vec<FieldQuery<'a>> {
    legs.iter()
        .map(|&(field, terms, weight)| FieldQuery {
            index: views[field],
            terms,
            stats: shard.stats(field, terms),
            params: Bm25Params::default(),
            weight,
        })
        .collect()
}

type Row = (u32, u64, Vec<(usize, usize, Vec<(u32, u32)>)>);

fn rows(hits: &[FusedDoc]) -> Vec<Row> {
    hits.iter()
        .map(|hit| (hit.doc_id, hit.score.to_bits(), hit.term_offsets.clone()))
        .collect()
}

/// No floor, floors at and just above the oracle's ranks, and one nothing
/// reaches.
fn floors(oracle: &[FusedDoc]) -> Vec<f64> {
    let mut floors = vec![f64::NEG_INFINITY, 1e9];
    for hit in [oracle.first(), oracle.get(oracle.len() / 2), oracle.last()] {
        floors.extend(hit.map(|hit| hit.score));
        floors.extend(hit.map(|hit| hit.score.next_up()));
    }
    floors
}

/// One number per row, over `0..1000`; every seventh row has none.
struct Years;

impl NumericRead for Years {
    fn value(&self, _: usize, row: u32) -> Option<f64> {
        (!row.is_multiple_of(7)).then(|| f64::from(row.wrapping_mul(389) % 1000))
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

fn chain(ops: Vec<StageOp>) -> ScoreChain {
    let stage = |op| Stage {
        op,
        column: Some(ColumnRef::Numeric(0)),
        min_max: (0.0, 999.0),
    };
    ScoreChain {
        stages: ops.into_iter().map(stage).collect(),
    }
}

/// A chain moves the score of a whole document, so the pruned scorer has to
/// bound blocks by what the chain can make of them: over several fields,
/// with a phrase group and without, scores raised, damped and sent negative.
#[test]
fn a_score_chain_prunes_several_fields_to_the_exhaustive_answer() {
    let (origin, scale) = (500.0, 250.0);
    let chains = [
        chain(vec![StageOp::AddLinear { weight: 0.01 }]),
        chain(vec![StageOp::MultExpDecay { origin, scale }]),
        chain(vec![
            StageOp::AddLinear { weight: -0.002 },
            StageOp::MultExpDecay { origin, scale },
            StageOp::MultLog { weight: 0.4 },
        ]),
    ];
    let mut rng = Rng(0x5092);
    let mut skipped = [0; 2];
    for round in 0..30 {
        let chain = Some((&chains[round % 3], &Years as &dyn NumericRead));
        let (body, concepts) = (terms("w", 5), terms("$phrase:", 3));
        let shard = Shard::random(&mut rng, "chained.bm25", 900, [&body, &concepts]);
        let weights = [rng.pick([0.0, 0.5, 1.0, 3.0]), 1.0, 2.0];
        let legs = [(0, &body[..], 1.0), (1, &concepts[..], 1.5)];
        let reader = [shard.reader.field(0), shard.reader.field(1)];
        let fields = queries(&shard, &legs, &[&reader[0], &reader[1]]);
        let group = Phrase {
            field: 1,
            weights: &weights,
        };
        let k = rng.within(1, 30);
        for (at, phrase) in [None, Some(group)].into_iter().enumerate() {
            let all = top_k_fused_exhaustive(&fields, TopK::new(k).chain(chain), phrase);
            assert_eq!(all.len(), k);
            for floor in floors(&all) {
                let request = || TopK::new(k).floor(floor).chain(chain);
                let want = top_k_fused_exhaustive(&fields, request(), phrase);
                let mut prune = PruneStats::default();
                let request = request().prune_stats(&mut prune);
                let got = match phrase {
                    Some(phrase) => top_k_fused_phrase(&fields, request, phrase),
                    None => top_k_fused(&fields, request),
                };
                assert_eq!(
                    rows(&got),
                    rows(&want),
                    "round {round} group {at} k {k} floor {floor:e}"
                );
                skipped[at] += prune.blocks_skipped;
            }
        }
    }
    assert!(skipped.iter().all(|&blocks| blocks > 0), "{skipped:?}");
}

#[test]
fn a_pruned_phrase_group_answers_what_the_exhaustive_scorer_does() {
    let mut rng = Rng(0x509);
    let mut skipped = 0;
    for round in 0..40 {
        let body = terms("w", rng.within(1, 8));
        let concepts = terms("$phrase:", rng.within(1, 6));
        let rows_held = rng.within(1, 900) as u32;
        let shard = Shard::random(&mut rng, "phrase_group.bm25", rows_held, [&body, &concepts]);
        let weights: Vec<f64> = concepts
            .iter()
            .map(|_| rng.pick([0.0, 0.5, 1.0, 3.0]))
            .collect();
        let weight = rng.pick([0.0, 0.3, 1.0, 2.5]);
        let (body_leg, group_leg) = ((0, &body[..], weight), (1, &concepts[..], 1.0));
        let store = [shard.store.field(0), shard.store.field(1)];
        let reader = [shard.reader.field(0), shard.reader.field(1)];
        for (legs, field) in [([body_leg, group_leg], 1), ([group_leg, body_leg], 0)] {
            let phrase = Phrase {
                field,
                weights: &weights,
            };
            let plain = queries(&shard, &legs, &[&store[0], &store[1]]);
            let pruned = queries(&shard, &legs, &[&reader[0], &reader[1]]);
            let k = rng.within(1, 30);
            let oracle = top_k_fused_exhaustive(&plain, k, Some(phrase));
            for floor in floors(&oracle) {
                let want = top_k_fused_exhaustive(&plain, TopK::new(k).floor(floor), Some(phrase));
                let mut prune = PruneStats::default();
                let got = top_k_fused_phrase(
                    &pruned,
                    TopK::new(k).floor(floor).prune_stats(&mut prune),
                    phrase,
                );
                assert_eq!(
                    rows(&got),
                    rows(&want),
                    "round {round} k {k} floor {floor:e}"
                );
                skipped += prune.blocks_skipped;
                let unpruned = top_k_fused_phrase(&plain, TopK::new(k).floor(floor), phrase);
                assert_eq!(rows(&unpruned), rows(&want), "a shard without impacts");
            }
        }
    }
    assert!(skipped > 0, "the pruned route skipped nothing");
}

/// Candidates arrive while the scan runs, they hold every hit, and a floor
/// handed in mid-scan ends the work that can no longer matter.
#[test]
fn a_phrase_scan_streams_its_candidates_and_takes_a_live_floor() {
    let mut rng = Rng(0x5091);
    let (body, concepts) = (terms("w", 3), terms("$phrase:", 3));
    let shard = Shard::random(&mut rng, "phrase_stream.bm25", 4_000, [&body, &concepts]);
    let legs = [(0, &body[..], 1.0), (1, &concepts[..], 1.0)];
    let reader = [shard.reader.field(0), shard.reader.field(1)];
    let fields = queries(&shard, &legs, &[&reader[0], &reader[1]]);
    let phrase = Phrase {
        field: 1,
        weights: &[1.0, 2.0, 3.0],
    };
    let oracle = top_k_fused_exhaustive(&fields, 10, Some(phrase));
    let scan = |external: Option<f32>| {
        let mut sent: Vec<(u32, u32)> = Vec::new();
        let mut evaluated = PruneStats::default();
        let mut hook = |_: Option<f32>| external;
        let mut sink = |doc: u32, score: f32| sent.push((doc, score.to_bits()));
        let request = TopK::new(10)
            .live(Some(&mut hook))
            .candidate(Some(&mut sink))
            .prune_stats(&mut evaluated);
        let hits = top_k_fused_phrase(&fields, request, phrase);
        (hits, sent, evaluated.candidates_evaluated)
    };
    let (alone, sent, evaluated) = scan(None);
    assert_eq!(rows(&alone), rows(&oracle));
    assert!(sent.len() > 10, "more than the final hits were sent");
    for hit in &oracle {
        let row = (hit.doc_id, (hit.score as f32).to_bits());
        assert!(sent.contains(&row), "hit {row:?} was never sent");
    }
    // The 10th score, one step down, as another shard's floor would be.
    let floor = (oracle[9].score as f32).next_down();
    let (floored, _, fewer) = scan(Some(floor));
    assert_eq!(rows(&floored), rows(&oracle));
    assert!(
        fewer < evaluated,
        "{fewer} documents scored, {evaluated} alone"
    );
}
