//! Exhaustive lexical accumulation with wire-score ranking.

use super::request::{Controls, Flat, Hooks};
use super::{idf, passes, tf_norm, FieldQuery, FusedDoc, Phrase, ScoredDoc};
use std::collections::HashMap;

/// Membership of matched query terms or `(field, term)` pairs recorded during
/// accumulation.
trait Members: Default {
    fn insert(&mut self, position: usize);
    fn into_positions(self, count: usize) -> impl Iterator<Item = usize>;
}

impl Members for () {
    fn insert(&mut self, _position: usize) {}

    fn into_positions(self, _count: usize) -> impl Iterator<Item = usize> {
        std::iter::empty()
    }
}

impl Members for u64 {
    fn insert(&mut self, position: usize) {
        *self |= 1u64 << position;
    }

    fn into_positions(self, count: usize) -> impl Iterator<Item = usize> {
        (0..count).filter(move |&ti| (self >> ti) & 1 == 1)
    }
}

impl Members for Vec<u32> {
    fn insert(&mut self, position: usize) {
        self.push(position as u32);
    }

    fn into_positions(self, _count: usize) -> impl Iterator<Item = usize> {
        self.into_iter().map(|ti| ti as usize)
    }
}

/// The production exhaustive scorer: accumulates over the doc/tf run and
/// fetches offsets only for the `k` survivors. A finite floor drops
/// documents below it before ranking.
pub(super) fn flat(
    query: &Flat<'_>,
    controls: &Controls<'_>,
    hooks: &mut Hooks<'_>,
) -> Vec<ScoredDoc> {
    debug_assert_eq!(query.terms.len(), query.stats.dfs.len());
    if controls.k == 0 {
        return Vec::new();
    }
    if !controls.include_offsets {
        flat_with::<()>(query, controls, hooks)
    } else if query.terms.len() <= 64 {
        flat_with::<u64>(query, controls, hooks)
    } else {
        flat_with::<Vec<u32>>(query, controls, hooks)
    }
}

fn flat_with<M: Members>(
    query: &Flat<'_>,
    controls: &Controls<'_>,
    hooks: &mut Hooks<'_>,
) -> Vec<ScoredDoc> {
    let Flat {
        store,
        terms,
        stats,
        params,
    } = *query;
    let avgdl = stats.avgdl();
    let mut scores: HashMap<u32, (f64, M)> = HashMap::new();
    for (ti, term) in terms.iter().enumerate() {
        if stats.dfs[ti] == 0 {
            continue;
        }
        let idf = idf(stats.doc_count, stats.dfs[ti]);
        store.for_each_doc_tf(term, &mut |doc_id, tf| {
            let contribution = idf * tf_norm(params, tf, store.doc_length(doc_id), avgdl);
            let entry = scores.entry(doc_id).or_default();
            entry.0 += contribution;
            entry.1.insert(ti);
        });
    }
    let floor = controls.floor.is_finite().then_some(controls.floor);
    let mut docs: Vec<(u32, f64, M)> = scores
        .into_iter()
        .filter(|&(doc_id, _)| passes(controls.filter, doc_id))
        .map(|(doc_id, (score, members))| (doc_id, controls.finish(score, doc_id), members))
        .filter(|(_, score, _)| floor.is_none_or(|floor| *score >= floor))
        .collect();
    super::ranking::sort_truncate(&mut docs, controls.k);
    hooks.offer_all(docs.iter().map(|&(doc_id, score, _)| (doc_id, score)));
    hooks.render(
        docs.into_iter(),
        |&(_, score, _)| score,
        |(doc_id, score, members)| {
            let term_offsets = if controls.include_offsets {
                members
                    .into_positions(terms.len())
                    .map(|ti| (ti, store.posting_offsets(&terms[ti], doc_id)))
                    .collect()
            } else {
                Vec::new()
            };
            ScoredDoc {
                doc_id,
                score,
                term_offsets,
            }
        },
    )
}

/// Per-document fused accumulation state: additive base score, strongest
/// phrase-group contribution, and matched `(field, term)` positions.
#[derive(Default)]
struct FusedAccum<M> {
    base: f64,
    group: Option<f64>,
    members: M,
}

impl<M: Members> FusedAccum<M> {
    fn accumulate(
        &mut self,
        contribution: f64,
        group: Option<Phrase<'_>>,
        term: usize,
        pair_idx: usize,
    ) {
        match group {
            Some(group) => {
                let weighted = contribution * group.weights[term];
                self.group = Some(self.group.unwrap_or(0.0).max(weighted));
            }
            None => self.base += contribution,
        }
        self.members.insert(pair_idx);
    }

    fn finish_score(&self, phrase: Option<Phrase<'_>>) -> f64 {
        match phrase {
            Some(_) => self.base + self.group.unwrap_or(0.0),
            None => self.base,
        }
    }
}

/// The fused exhaustive scorer: a weighted per-field sum, accumulated in
/// field-id then term-index order. With a [`Phrase`] group, that field
/// contributes only its strongest weighted term instead of a sum. The chain
/// applies to the whole sum, and a finite floor drops documents below it before ranking.
pub(super) fn fused(
    fields: &[FieldQuery<'_>],
    controls: &Controls<'_>,
    phrase: Option<Phrase<'_>>,
    hooks: &mut Hooks<'_>,
) -> Vec<FusedDoc> {
    for fq in fields {
        debug_assert_eq!(fq.terms.len(), fq.stats.dfs.len());
    }
    if controls.k == 0 {
        return Vec::new();
    }
    let total_pairs: usize = fields.iter().map(|fq| fq.terms.len()).sum();
    if !controls.include_offsets {
        fused_with::<()>(fields, controls, phrase, total_pairs, hooks)
    } else if total_pairs <= 64 {
        fused_with::<u64>(fields, controls, phrase, total_pairs, hooks)
    } else {
        fused_with::<Vec<u32>>(fields, controls, phrase, total_pairs, hooks)
    }
}

fn fused_with<M: Members>(
    fields: &[FieldQuery<'_>],
    controls: &Controls<'_>,
    phrase: Option<Phrase<'_>>,
    total_pairs: usize,
    hooks: &mut Hooks<'_>,
) -> Vec<FusedDoc> {
    let mut scores: HashMap<u32, FusedAccum<M>> = HashMap::new();
    let mut field_base = 0usize;
    for (fi, fq) in fields.iter().enumerate() {
        let group = phrase.filter(|phrase| phrase.field == fi);
        let avgdl = fq.stats.avgdl();
        for (ti, term) in fq.terms.iter().enumerate() {
            if fq.stats.dfs[ti] == 0 {
                continue;
            }
            let pair_idx = field_base + ti;
            let scale = fq.weight * idf(fq.stats.doc_count, fq.stats.dfs[ti]);
            fq.index.for_each_doc_tf(term, &mut |doc_id, tf| {
                let contribution =
                    scale * tf_norm(fq.params, tf, fq.index.doc_length(doc_id), avgdl);
                scores
                    .entry(doc_id)
                    .or_default()
                    .accumulate(contribution, group, ti, pair_idx);
            });
        }
        field_base += fq.terms.len();
    }
    let floor = controls.floor;
    let mut docs: Vec<(u32, f64, M)> = scores
        .into_iter()
        .filter(|&(doc_id, _)| passes(controls.filter, doc_id))
        .map(|(doc_id, accum)| {
            let score = controls.finish(accum.finish_score(phrase), doc_id);
            (doc_id, score, accum.members)
        })
        .filter(|(_, score, _)| !floor.is_finite() || *score >= floor)
        .collect();
    super::ranking::sort_truncate(&mut docs, controls.k);
    let pairs: Vec<(usize, usize)> = if controls.include_offsets && !docs.is_empty() {
        fields
            .iter()
            .enumerate()
            .flat_map(|(fi, fq)| (0..fq.terms.len()).map(move |ti| (fi, ti)))
            .collect()
    } else {
        Vec::new()
    };
    hooks.offer_all(docs.iter().map(|&(doc_id, score, _)| (doc_id, score)));
    hooks.render(
        docs.into_iter(),
        |&(_, score, _)| score,
        |(doc_id, score, members)| {
            let term_offsets = if controls.include_offsets {
                members
                    .into_positions(total_pairs)
                    .map(|pair_idx| {
                        let (fi, ti) = pairs[pair_idx];
                        let fq = &fields[fi];
                        (fi, ti, fq.index.posting_offsets(&fq.terms[ti], doc_id))
                    })
                    .collect()
            } else {
                Vec::new()
            };
            FusedDoc {
                doc_id,
                score,
                term_offsets,
            }
        },
    )
}
