//! The selections behind one shard's raw hybrid legs, and what they may hold.

use crate::fusion::{LegBudget, LegCut};
use crate::node::*;
use crate::vector::VectorCapability;

/// Raw leg hits as `(global_doc_id, raw_score)`, score-descending.
pub(super) type RawLeg = Vec<(u64, f64)>;

/// Scan for the best `query.k` rows and, with `max_ties`, every row that
/// ties the last one. An approximate selection has no exact last row, so
/// its ties are left as it found them.
pub(super) fn scan_vector_leg(
    index: &VectorIndex,
    mut query: BatchQuery<'_>,
    max_ties: Option<usize>,
    chunk_blocks: usize,
) -> Result<(Vec<crate::chunked::ChunkHit>, crate::chunked::ScanStats), Status> {
    let scan = |query| {
        let (external, publish) = (&mut |_| None, &mut |_, _| false);
        let mut answers =
            crate::chunked::chunked_topk_batch(index, &[query], chunk_blocks, external, publish);
        let answer = answers.pop().expect("one query in, one result out");
        (answer.hits, answer.stats)
    };
    let exact = index
        .descriptor()
        .capabilities
        .contains(&VectorCapability::ExhaustiveCompletion)
        && !query.controls.staged;
    let Some(max_ties) = max_ties.filter(|_| exact) else {
        return Ok(scan(query));
    };
    // As for the lexical leg: one row more says whether a tie goes on past
    // the cut, and only then a second scan collects it, up to the limit. The
    // caller holds the shard's read lock, so both see the same rows.
    let k = query.k;
    query.k = k + 1;
    let (mut hits, mut stats) = scan(query);
    if hits.len() <= k {
        return Ok((hits, stats));
    }
    let last = hits[k - 1].score;
    if hits[k].score < last {
        hits.truncate(k);
        return Ok((hits, stats));
    }
    query.k = k + max_ties + 1;
    query.prune_floor = Some(last);
    let (hits, again) = scan(query);
    LegCut {
        k,
        max_ties: Some(max_ties),
    }
    .check("vector", hits.len())?;
    stats.chunk_calls += again.chunk_calls;
    stats.candidates_collected += again.candidates_collected;
    stats.floors_offered += again.floors_offered;
    stats.bytes_scanned += again.bytes_scanned;
    stats.scan_nanos += again.scan_nanos;
    Ok((hits, stats))
}

/// The rerank candidate of every row of `legs` whose slot has one. Refused
/// as soon as the rows weigh more than `budget`; a row of both legs is sent
/// in both.
pub(super) fn rerank_candidates(
    offset: u64,
    legs: [(&str, &RawLeg); 2],
    budget: &mut LegBudget,
    candidate_for: impl Fn(u32) -> Option<crate::pb::RerankCandidatePayload>,
) -> Result<HashMap<u64, crate::pb::RerankCandidatePayload>, Status> {
    let mut candidates = HashMap::new();
    for (leg, rows) in legs {
        for &(doc_id, _) in rows {
            if let std::collections::hash_map::Entry::Vacant(entry) = candidates.entry(doc_id) {
                let slot = doc_id.checked_sub(offset).map(u32::try_from);
                if let Some(candidate) = slot.and_then(Result::ok).and_then(&candidate_for) {
                    entry.insert(candidate);
                }
            }
            budget.row(leg, candidates.get(&doc_id))?;
        }
    }
    Ok(candidates)
}

pub(super) fn score_bm25_leg(
    index: &dyn Bm25Index,
    terms: &[String],
    stats: &bm25::CorpusStats,
    params: Bm25Params,
    filter: bm25::FilterCtx<'_>,
    block_max: bool,
    cut: LegCut,
) -> Result<Vec<bm25::ScoredDoc>, Status> {
    let best = |k: usize, floor: f64| {
        let request = bm25::TopK::new(k)
            .floor(floor)
            .filter(filter)
            .block_max(block_max)
            .include_offsets(false);
        bm25::top_k(index, terms, stats, params, request)
    };
    let Some(max_ties) = cut.max_ties else {
        return Ok(best(cut.k, f64::NEG_INFINITY));
    };
    // One row more says whether a tie goes on past the cut.
    let mut docs = best(cut.k + 1, f64::NEG_INFINITY);
    let Some(next) = docs.get(cut.k) else {
        return Ok(docs);
    };
    // Rows tie as the coordinator sees them: by the score on the wire.
    let last = docs[cut.k - 1].score as f32;
    if (next.score as f32) < last {
        docs.truncate(cut.k);
        return Ok(docs);
    }
    // A score that rounds to `last` is above the next lower wire score.
    let floor = f64::from(last.next_down());
    docs = best(cut.k + max_ties + 1, floor);
    docs.retain(|doc| doc.score as f32 >= last);
    cut.check("lexical", docs.len())?;
    Ok(docs)
}

#[cfg(test)]
mod tests {
    use super::{score_bm25_leg, LegCut};
    use crate::bm25::{Bm25Params, CorpusStats};
    use crate::postings::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct OffsetSpy<'a>(&'a dyn Bm25Index, AtomicUsize);

    macro_rules! fwd {
        ($($name:ident(&self $(, $arg:ident: $ty:ty)*) -> $ret:ty;)*) => {
            $(fn $name(&self $(, $arg: $ty)*) -> $ret { self.0.$name($($arg),*) })*
        };
    }

    impl Bm25Index for OffsetSpy<'_> {
        fwd! {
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

    #[test]
    fn bm25_leg_skips_posting_offsets_on_heap_and_pruned_readers() {
        let mut store = Bm25Store::new();
        for d in 0..160u32 {
            let terms = vec![("court".into(), 1 + (d % 3), vec![(0, 5)])];
            store.add_document(d, format!("doc {d}"), AnalyzedDoc::body(terms, 3));
        }
        let path = std::env::temp_dir().join(format!("hybrid_leg_spy_{}.bm25", std::process::id()));
        store.save(&path).unwrap();
        let reader = Bm25Reader::open(&path).unwrap();
        let terms = vec!["court".to_string()];
        let stats = CorpusStats {
            doc_count: 160,
            total_doc_length: 480,
            dfs: vec![160],
        };
        for target in [&store as &dyn Bm25Index, &reader as &dyn Bm25Index] {
            let spy = OffsetSpy(target, AtomicUsize::new(0));
            // Frequency 3 comes every third document, and all lengths are
            // equal, so 53 documents tie for the best score.
            for (k, max_ties, len) in [
                (5, None, Some(5)),
                (5, Some(48), Some(53)),
                (5, Some(47), None),
                (53, Some(0), Some(53)),
                (54, Some(52), Some(106)),
                (54, Some(51), None),
                (200, Some(0), Some(160)),
            ] {
                for block_max in [false, true] {
                    let params = Bm25Params::default();
                    let cut = LegCut { k, max_ties };
                    let leg = score_bm25_leg(&spy, &terms, &stats, params, None, block_max, cut);
                    assert_eq!(spy.1.load(Ordering::Relaxed), 0);
                    let (Some(len), Ok(hits)) = (len, &leg) else {
                        let refused = leg.expect_err("a tie of more rows than allowed");
                        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
                        assert!(refused.message().contains("lexical leg"), "{refused}");
                        assert_eq!(len, None, "{cut:?}");
                        continue;
                    };
                    assert_eq!(hits.len(), len, "{cut:?}");
                    assert!(hits.iter().all(|h| h.term_offsets.is_empty()));
                    assert!(hits.iter().take(53).all(|h| h.doc_id % 3 == 2));
                }
            }
        }
        let _ = std::fs::remove_file(&path);
    }

    /// 600 rows of three vectors, 200 of each, over several blocks: the
    /// second scan finds the ties the first one left out, and a tie of one
    /// row more than allowed is refused.
    #[test]
    fn a_vector_leg_holds_its_last_tie_or_is_refused() {
        use super::scan_vector_leg;
        use crate::chunked::BatchQuery;
        const DIM: usize = 16;
        let distinct = crate::harness::unit_vectors(3, DIM, 0x5480_0003);
        let (shift, scale) = crate::harness::fit_calibration(DIM, 4, &distinct);
        let mut index = crate::harness::seeded_index(DIM, 4, &shift, &scale);
        index.add(&distinct.repeat(200), DIM).unwrap();
        let scan = |k, max_ties, chunk_blocks| {
            let query = BatchQuery {
                vector: &distinct[..DIM],
                k,
                keep_ties: false,
                allow: None,
                enumerate_max_rows: None,
                controls: Default::default(),
                patience: None,
                floor_prune: None,
                prune_floor: None,
                opportunistic_hops: None,
            };
            scan_vector_leg(&index, query, max_ties, chunk_blocks)
                .map(|(hits, _)| hits.iter().map(|hit| hit.slot).collect::<Vec<_>>())
        };
        let best: Vec<u32> = (0..200).map(|at| at * 3).collect();
        for chunk_blocks in [1, 4, 100] {
            assert_eq!(scan(5, None, chunk_blocks).unwrap(), best[..5]);
            assert_eq!(scan(5, Some(195), chunk_blocks).unwrap(), best);
            assert_eq!(scan(200, Some(0), chunk_blocks).unwrap(), best);
            assert_eq!(scan(201, Some(199), chunk_blocks).unwrap().len(), 400);
            assert_eq!(scan(700, Some(0), chunk_blocks).unwrap().len(), 600);
            let refused = scan(5, Some(194), chunk_blocks).unwrap_err();
            assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
            assert!(refused.message().contains("vector leg"), "{refused}");
        }
    }

    #[test]
    fn rerank_candidates_stop_where_the_answer_is_full() {
        use super::rerank_candidates;
        use crate::fusion::LegBudget;
        let (vector, lexical) = (vec![(10, 1.0), (11, 0.5)], vec![(11, 3.0), (12, 2.0)]);
        let legs = || [("vector", &vector), ("lexical", &lexical)];
        let read = AtomicUsize::new(0);
        let candidate_for = |slot: u32| {
            read.fetch_add(1, Ordering::Relaxed);
            (slot != 2).then(|| crate::pb::RerankCandidatePayload {
                text: "a".repeat(100),
                ..Default::default()
            })
        };
        let mut budget = LegBudget::new(2, 1_000);
        let all = rerank_candidates(10, legs(), &mut budget, candidate_for).unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(read.swap(0, Ordering::Relaxed), 3);
        // Row 11 counts in each leg: the third row is one too many.
        let mut budget = LegBudget::new(2, 300);
        let refused = rerank_candidates(10, legs(), &mut budget, candidate_for).unwrap_err();
        assert!(refused.message().contains("lexical leg"), "{refused}");
        assert_eq!(read.load(Ordering::Relaxed), 2);
    }
}
