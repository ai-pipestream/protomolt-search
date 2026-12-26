//! Flat and fused block-max scans share one loop and one emission path.

use super::pruned_scan::{Cutoff, Scan};
use super::ranking::HeapEntry;
use super::request::{Controls, Flat, Hooks, TopK};
use super::{exhaustive, passes, FieldQuery, FusedDoc, Phrase, PruneStats, ScoredDoc};

/// The most steps of the loop from one poll of the live hook to the next. A
/// raised k-th best polls at once. A poll in every step cost a streamed
/// query over a million rows 0.15 ms of 6; 64 steps take some 15 microseconds.
const STEPS_PER_POLL: usize = 64;

/// The block-max loop over every (field, term) pair, or `None` when
/// pruning is unavailable and the caller must fall back.
fn run(
    fields: &[FieldQuery<'_>],
    phrase: Option<Phrase<'_>>,
    mut controls: Controls<'_>,
    prune: &mut PruneStats,
    hooks: &mut Hooks<'_>,
) -> Option<Vec<HeapEntry>> {
    if !controls.block_max {
        return None;
    }
    let pairs = super::pruned_cursor::open(fields, phrase, prune)?;
    let mut scan = Scan::new(pairs, fields, phrase);
    let (mut to_poll, mut told) = (0, None);
    while !scan.pairs.is_empty() {
        let kth = (scan.heap.len() >= controls.k)
            .then(|| super::ranking::wire_score(scan.heap.peek().expect("full heap").score));
        let due = to_poll == 0 || kth != told;
        to_poll = if due { STEPS_PER_POLL } else { to_poll } - 1;
        told = kth;
        if let Some(hook) = hooks.live.as_mut().filter(|_| due) {
            if let Some(external) = hook(kth.map(f32::next_down)) {
                let external = super::inclusive_floor(external);
                if external > controls.floor {
                    controls.floor = external;
                }
            }
        }
        let cutoff = Cutoff {
            floor: controls.floor,
            kth,
            chain: controls.chain,
        };
        if scan.whole_inert(&cutoff) {
            break;
        }
        if scan.skip_bounds(&cutoff) {
            continue;
        }
        let Some(doc) = scan.candidate(&cutoff) else {
            continue;
        };
        if cutoff.inert(scan.bound(fields, doc)) {
            scan.advance(doc, true);
            continue;
        }
        let score = scan.score(doc, controls.chain, prune);
        if passes(controls.filter, doc) && score >= controls.floor {
            // A row that its own shard's best k leave out is in no answer.
            let admitted = scan.admit(doc, score, controls.k, controls.include_offsets);
            if let Some(sink) = hooks.candidate.as_mut().filter(|_| admitted) {
                sink.offer(doc, score as f32);
            }
        }
        scan.advance(doc, false);
    }
    Some(scan.finish(controls.floor, prune))
}

/// Decode offsets for the matched `(field, term)` pairs in query order.
fn matched(
    fields: &[FieldQuery<'_>],
    pairs: &[(usize, usize)],
    entry: &HeapEntry,
) -> Vec<super::FusedTermOffset> {
    entry
        .matched
        .iter()
        .map(|&position| {
            let (field, term) = pairs[position];
            let query = &fields[field];
            let offsets = query
                .index
                .posting_offsets(&query.terms[term], entry.doc_id);
            (field, term, offsets)
        })
        .collect()
}

/// Run the block-max loop with the request's skip counters, if any.
fn scan(
    fields: &[FieldQuery<'_>],
    phrase: Option<Phrase<'_>>,
    controls: Controls<'_>,
    prune: Option<&mut PruneStats>,
    hooks: &mut Hooks<'_>,
) -> Option<Vec<HeapEntry>> {
    let mut scratch = PruneStats::default();
    let prune = match prune {
        Some(prune) => prune,
        None => &mut scratch,
    };
    run(fields, phrase, controls, prune, hooks)
}

pub(super) fn flat(query: &Flat<'_>, request: TopK<'_>) -> Vec<ScoredDoc> {
    let (controls, mut hooks, prune) = request.split();
    if controls.k == 0 {
        return Vec::new();
    }
    let fields = [FieldQuery {
        index: query.store,
        terms: query.terms,
        stats: query.stats.clone(),
        params: query.params,
        weight: 1.0,
    }];
    let Some(entries) = scan(&fields, None, controls, prune, &mut hooks) else {
        return exhaustive::flat(query, &controls, &mut hooks);
    };
    hooks.render(
        entries.into_iter(),
        |entry| entry.score,
        |entry| {
            let term_offsets = if controls.include_offsets {
                entry
                    .matched
                    .iter()
                    .map(|&term| {
                        (
                            term,
                            query
                                .store
                                .posting_offsets(&query.terms[term], entry.doc_id),
                        )
                    })
                    .collect()
            } else {
                Vec::new()
            };
            ScoredDoc {
                doc_id: entry.doc_id,
                score: entry.score,
                term_offsets,
            }
        },
    )
}

pub(super) fn fused(
    fields: &[FieldQuery<'_>],
    request: TopK<'_>,
    phrase: Option<Phrase<'_>>,
) -> Vec<FusedDoc> {
    let (controls, mut hooks, prune) = request.split();
    if controls.k == 0 {
        return Vec::new();
    }
    let Some(entries) = scan(fields, phrase, controls, prune, &mut hooks) else {
        return exhaustive::fused(fields, &controls, phrase, &mut hooks);
    };
    let pairs: Vec<(usize, usize)> = if controls.include_offsets && !entries.is_empty() {
        fields
            .iter()
            .enumerate()
            .flat_map(|(field, query)| (0..query.terms.len()).map(move |term| (field, term)))
            .collect()
    } else {
        Vec::new()
    };
    hooks.render(
        entries.into_iter(),
        |entry| entry.score,
        |entry| FusedDoc {
            doc_id: entry.doc_id,
            score: entry.score,
            term_offsets: if controls.include_offsets {
                matched(fields, &pairs, &entry)
            } else {
                Vec::new()
            },
        },
    )
}
