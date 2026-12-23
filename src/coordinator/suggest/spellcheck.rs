//! Field-scoped contextual spellchecker integration for `TermSuggest`.

use std::collections::{BTreeMap, BTreeSet};

use super::*;
use crate::pb::{AnalysisSpec, TermCandidate, TermSuggestion};
use crate::turbo_bridge::query_plan::{spellcheck_query_edits, ContextualSpellEdit};

/// Request context for verifying and merging contextual spellchecker edits.
pub(super) struct SpellcheckMerge<'a> {
    pub(super) field: &'a str,
    pub(super) text: &'a str,
    pub(super) analysis: Option<&'a AnalysisSpec>,
    pub(super) scan_prefixes: &'a [String],
    pub(super) unions: &'a [DictionaryUnion],
    pub(super) limit: usize,
    pub(super) always: bool,
}

/// Analyzed `(slot_index, replacement_term, surface_edit_distance)` candidate.
struct ResolvedEdit {
    slot: usize,
    replacement: String,
    distance: u32,
}

fn scanned_stats(
    term: &str,
    scan_prefixes: &[String],
    unions: &[DictionaryUnion],
) -> Option<Option<(u64, u32)>> {
    for (prefix, union) in scan_prefixes.iter().zip(unions) {
        if term.starts_with(prefix.as_str()) {
            return Some(union.get(term).copied().filter(|&(df, _)| df > 0));
        }
    }
    None
}

fn apply_contextual_candidates(
    out: &mut [TermSuggestion],
    resolved: Vec<ResolvedEdit>,
    scan_prefixes: &[String],
    unions: &[DictionaryUnion],
    uncovered_stats: &DictionaryUnion,
    limit: usize,
) {
    let mut per_slot: Vec<Vec<TermCandidate>> = vec![Vec::new(); out.len()];
    for edit in resolved {
        let stats = match scanned_stats(&edit.replacement, scan_prefixes, unions) {
            Some(found) => found,
            None => uncovered_stats
                .get(&edit.replacement)
                .copied()
                .filter(|&(df, _)| df > 0),
        };
        let Some((df, shards)) = stats else {
            continue;
        };
        let slot_cands = &mut per_slot[edit.slot];
        if let Some(existing) = slot_cands.iter_mut().find(|c| c.term == edit.replacement) {
            existing.distance = existing.distance.min(edit.distance);
            continue;
        }
        slot_cands.push(TermCandidate {
            term: edit.replacement,
            df,
            distance: edit.distance,
            shards,
        });
    }
    for (entry, mut contextual) in out.iter_mut().zip(per_slot) {
        if contextual.is_empty() {
            continue;
        }
        entry
            .candidates
            .retain(|cand| !contextual.iter().any(|ctx| ctx.term == cand.term));
        contextual.append(&mut entry.candidates);
        contextual.truncate(limit);
        entry.candidates = contextual;
    }
}

impl CoordinatorServiceImpl {
    /// Merge field-verified contextual spellchecker candidates ahead of
    /// dictionary edit-distance candidates on analyzed query slots.
    pub(super) async fn merge_spellcheck(
        &self,
        out: &mut [TermSuggestion],
        ctx: &SpellcheckMerge<'_>,
    ) -> Result<(), Status> {
        let Some(checker) = self.spellchecker_for(ctx.field) else {
            return Ok(());
        };
        let Some((_, edits)) = spellcheck_query_edits(checker, ctx.text) else {
            return Ok(());
        };
        let resolved = self.resolve_spell_edits(out, &edits, ctx).await?;
        if resolved.is_empty() {
            return Ok(());
        }
        let mut uncovered = BTreeSet::new();
        for edit in &resolved {
            if scanned_stats(&edit.replacement, ctx.scan_prefixes, ctx.unions).is_none() {
                uncovered.insert(edit.replacement.clone());
            }
        }
        let uncovered_terms: Vec<String> = uncovered.into_iter().collect();
        let uncovered_stats = self
            .query_field_term_stats(ctx.field, &uncovered_terms)
            .await?;
        apply_contextual_candidates(
            out,
            resolved,
            ctx.scan_prefixes,
            ctx.unions,
            &uncovered_stats,
            ctx.limit,
        );
        Ok(())
    }

    async fn resolve_spell_edits(
        &self,
        out: &[TermSuggestion],
        edits: &[ContextualSpellEdit],
        ctx: &SpellcheckMerge<'_>,
    ) -> Result<Vec<ResolvedEdit>, Status> {
        let mut cache: BTreeMap<String, Option<String>> = BTreeMap::new();
        let mut resolved = Vec::with_capacity(edits.len());
        for edit in edits {
            let Some(orig_term) = self
                .analyze_spell_token(&edit.original, ctx.analysis, &mut cache)
                .await?
            else {
                continue;
            };
            let Some(slot) = out.iter().position(|t| t.term == orig_term) else {
                continue;
            };
            if out[slot].df > 0 && !ctx.always {
                continue;
            }
            let Some(repl_term) = self
                .analyze_spell_token(&edit.replacement, ctx.analysis, &mut cache)
                .await?
            else {
                continue;
            };
            if repl_term == orig_term {
                continue;
            }
            resolved.push(ResolvedEdit {
                slot,
                replacement: repl_term,
                distance: edit.distance,
            });
        }
        Ok(resolved)
    }

    async fn analyze_spell_token(
        &self,
        token: &str,
        spec: Option<&AnalysisSpec>,
        cache: &mut BTreeMap<String, Option<String>>,
    ) -> Result<Option<String>, Status> {
        if let Some(cached) = cache.get(token) {
            return Ok(cached.clone());
        }
        let addr = self.analysis_addr.as_deref().ok_or_else(|| {
            Status::unavailable("no analysis backend configured on the coordinator (analysis_addr)")
        })?;
        let analyzed = crate::analyzer::analyze_document(addr, token, spec)
            .await?
            .into_body();
        let single = match analyzed.terms.as_slice() {
            [(term, _, _)] => Some(term.clone()),
            _ => None,
        };
        cache.insert(token.to_string(), single.clone());
        Ok(single)
    }
}
