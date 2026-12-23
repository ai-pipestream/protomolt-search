//! Field-scoped contextual spellchecker integration for `TermSuggest`.

use std::collections::{BTreeMap, BTreeSet};

use super::*;
use crate::pb::{AnalysisSpec, TermCandidate, TermSuggestion};
use crate::turbo_bridge::query_plan::{spellcheck_query_edits, ContextualSpellEdit};

#[cfg(test)]
#[path = "spellcheck_tests.rs"]
mod tests;

/// Request context for verifying and merging contextual spellchecker edits.
pub(super) struct SpellcheckMerge<'a> {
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

/// The spellchecker's edits for one request, prepared while the
/// dictionary scans run: each distinct edit token analyzed on its own
/// under the field's spec, and the field statistics of the replacement
/// terms no scan covers. [`CoordinatorServiceImpl::merge_spellcheck`]
/// matches it against the scanned slots afterwards.
pub(super) struct PreparedSpellcheck {
    edits: Vec<ContextualSpellEdit>,
    /// Per token: its single analyzed term, `None` when it analyzes to
    /// zero or several terms, or the analysis error. An error is raised
    /// only where the merge reaches that token, as a sequential pass would.
    analyzed: BTreeMap<String, Result<Option<String>, Status>>,
    /// Field statistics for the replacement terms that no scan prefix
    /// covers, fetched alongside the scans. It may name terms whose edit
    /// the merge then drops; their statistics are unused, and an error is
    /// raised only when the merge needs one of them.
    uncovered: Result<DictionaryUnion, Status>,
}

impl PreparedSpellcheck {
    fn term(&self, token: &str) -> Result<Option<String>, Status> {
        self.analyzed.get(token).cloned().unwrap_or_else(|| {
            Err(Status::internal(format!(
                "spellcheck edit token {token:?} was not analyzed"
            )))
        })
    }
}

impl CoordinatorServiceImpl {
    /// Run the field's spellchecker over `text`, analyze every distinct
    /// edit token concurrently, then fetch statistics for the replacements
    /// outside `scan_prefixes` whose original is one of `terms`. `None`
    /// when the field has no spellchecker or it proposes no edit.
    pub(super) async fn prepare_spellcheck(
        &self,
        field: &str,
        text: &str,
        analysis: Option<&AnalysisSpec>,
        terms: &[String],
        scan_prefixes: &[String],
    ) -> Option<PreparedSpellcheck> {
        let checker = self.spellchecker_for(field)?;
        let (_, edits) = spellcheck_query_edits(checker, text)?;
        let mut tokens = BTreeSet::new();
        for edit in &edits {
            tokens.insert(edit.original.as_str());
            tokens.insert(edit.replacement.as_str());
        }
        let analyzed = self.analyze_tokens(analysis, tokens).await;
        let mut wanted = BTreeSet::new();
        for edit in &edits {
            let (Some(Ok(Some(orig))), Some(Ok(Some(repl)))) = (
                analyzed.get(&edit.original),
                analyzed.get(&edit.replacement),
            ) else {
                continue;
            };
            if repl != orig && terms.contains(orig) && !covered(repl, scan_prefixes) {
                wanted.insert(repl.clone());
            }
        }
        let wanted: Vec<String> = wanted.into_iter().collect();
        let uncovered = self.query_field_term_stats(field, &wanted).await;
        Some(PreparedSpellcheck {
            edits,
            analyzed,
            uncovered,
        })
    }

    /// Analyze each token alone, all in one task and at once: one
    /// analysis round trip of latency against a remote sidecar instead
    /// of one per token, and no task spawn for the in-process backends.
    async fn analyze_tokens(
        &self,
        spec: Option<&AnalysisSpec>,
        tokens: BTreeSet<&str>,
    ) -> BTreeMap<String, Result<Option<String>, Status>> {
        let Some(addr) = self.analysis_addr.as_deref() else {
            let missing = Status::unavailable(
                "no analysis backend configured on the coordinator (analysis_addr)",
            );
            return tokens
                .into_iter()
                .map(|token| (token.to_string(), Err(missing.clone())))
                .collect();
        };
        let mut calls: Vec<_> = tokens
            .iter()
            .map(|token| Box::pin(crate::analyzer::analyze_document(addr, token, spec)))
            .collect();
        let results = crate::analyzer::join_all(&mut calls).await;
        tokens
            .into_iter()
            .zip(results)
            .map(|(token, analyzed)| {
                let single = analyzed.map(|doc| match doc.into_body().terms.as_slice() {
                    [(term, _, _)] => Some(term.clone()),
                    _ => None,
                });
                (token.to_string(), single)
            })
            .collect()
    }

    /// Merge field-verified contextual spellchecker candidates ahead of
    /// dictionary edit-distance candidates on analyzed query slots.
    pub(super) fn merge_spellcheck(
        &self,
        out: &mut [TermSuggestion],
        ctx: &SpellcheckMerge<'_>,
        prepared: Option<PreparedSpellcheck>,
    ) -> Result<(), Status> {
        let Some(prepared) = prepared else {
            return Ok(());
        };
        let resolved = resolve_spell_edits(out, &prepared, ctx.always)?;
        if resolved.is_empty() {
            return Ok(());
        }
        let needs_stats = resolved
            .iter()
            .any(|edit| scanned_stats(&edit.replacement, ctx.scan_prefixes, ctx.unions).is_none());
        let empty = DictionaryUnion::new();
        let uncovered_stats = match (&prepared.uncovered, needs_stats) {
            (Ok(stats), _) => stats,
            (Err(status), true) => return Err(status.clone()),
            (Err(_), false) => &empty,
        };
        apply_contextual_candidates(
            out,
            resolved,
            ctx.scan_prefixes,
            ctx.unions,
            uncovered_stats,
            ctx.limit,
        );
        Ok(())
    }
}

/// Whether a scan prefix covers `term`, so the scans report its statistics.
fn covered(term: &str, scan_prefixes: &[String]) -> bool {
    scan_prefixes
        .iter()
        .any(|prefix| term.starts_with(prefix.as_str()))
}

/// Match the analyzed edits to slots, in edit order: an edit counts when
/// its original is a slot's term, that slot is missing from the field
/// (or the mode is ALWAYS), and its replacement analyzes to another term.
fn resolve_spell_edits(
    out: &[TermSuggestion],
    prepared: &PreparedSpellcheck,
    always: bool,
) -> Result<Vec<ResolvedEdit>, Status> {
    let mut resolved = Vec::with_capacity(prepared.edits.len());
    for edit in &prepared.edits {
        let Some(orig_term) = prepared.term(&edit.original)? else {
            continue;
        };
        let Some(slot) = out.iter().position(|t| t.term == orig_term) else {
            continue;
        };
        if out[slot].df > 0 && !always {
            continue;
        }
        let Some(repl_term) = prepared.term(&edit.replacement)? else {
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
