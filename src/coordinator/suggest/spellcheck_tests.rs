//! Which error a spellcheck merge returns when several prepared calls
//! failed, mirroring the sequential pass it replaced.

use super::*;

fn edit(original: &str, replacement: &str) -> ContextualSpellEdit {
    ContextualSpellEdit {
        original: original.into(),
        replacement: replacement.into(),
        distance: 1,
    }
}

fn slot(term: &str, df: u64) -> TermSuggestion {
    TermSuggestion {
        term: term.into(),
        df,
        candidates: Vec::new(),
        dictionary_terms_scanned: 0,
    }
}

fn prepared(
    edits: Vec<ContextualSpellEdit>,
    analyzed: &[(&str, Result<Option<&str>, Status>)],
    uncovered: Result<DictionaryUnion, Status>,
) -> PreparedSpellcheck {
    PreparedSpellcheck {
        edits,
        analyzed: analyzed
            .iter()
            .map(|(token, result)| {
                let result = result.clone().map(|term| term.map(str::to_string));
                (token.to_string(), result)
            })
            .collect(),
        uncovered,
    }
}

fn failed(token: &str) -> Result<Option<&'static str>, Status> {
    Err(Status::unavailable(format!("analysis of {token} failed")))
}

#[test]
fn a_failed_token_the_walk_skips_does_not_fail_the_request() {
    // "kort" is indexed (df 3) in MISSING mode, so its edit is skipped
    // before the replacement is needed; that replacement failed.
    let out = [slot("kort", 3)];
    let prep = prepared(
        vec![edit("kort", "court")],
        &[("kort", Ok(Some("kort"))), ("court", failed("court"))],
        Ok(DictionaryUnion::new()),
    );
    assert!(resolve_spell_edits(&out, &prep, false).unwrap().is_empty());
    // Nor does a failed replacement whose original matches no slot: the
    // walk ends that edit at the slot lookup.
    let prep = prepared(
        vec![edit("zzz", "yyy")],
        &[("zzz", Ok(Some("zzz"))), ("yyy", failed("yyy"))],
        Ok(DictionaryUnion::new()),
    );
    assert!(resolve_spell_edits(&out, &prep, false).unwrap().is_empty());
}

#[test]
fn the_first_failed_token_the_walk_reaches_is_the_error() {
    let out = [slot("kort", 0), slot("tarif", 0)];
    // Edit 1 reaches its replacement "court", which failed; edit 2's
    // original "tarif" failed too, but the walk stops at edit 1.
    let prep = prepared(
        vec![edit("kort", "court"), edit("tarif", "tariff")],
        &[
            ("kort", Ok(Some("kort"))),
            ("court", failed("court")),
            ("tarif", failed("tarif")),
            ("tariff", Ok(Some("tariff"))),
        ],
        Ok(DictionaryUnion::new()),
    );
    let err = error_of(resolve_spell_edits(&out, &prep, false));
    assert_eq!(err.message(), "analysis of court failed");
    // In ALWAYS mode an indexed slot still qualifies, so the same order holds.
    let out = [slot("kort", 5), slot("tarif", 0)];
    let err = error_of(resolve_spell_edits(&out, &prep, true));
    assert_eq!(err.message(), "analysis of court failed");
    // Swap the order: now edit 1's original is the first failure reached.
    let prep = prepared(
        vec![edit("tarif", "tariff"), edit("kort", "court")],
        &[
            ("kort", Ok(Some("kort"))),
            ("court", failed("court")),
            ("tarif", failed("tarif")),
            ("tariff", Ok(Some("tariff"))),
        ],
        Ok(DictionaryUnion::new()),
    );
    let err = error_of(resolve_spell_edits(&out, &prep, false));
    assert_eq!(err.message(), "analysis of tarif failed");
}

#[test]
fn a_statistics_error_counts_only_when_a_needed_term_is_uncovered() {
    let coord = CoordinatorServiceImpl::with_local_nodes(Vec::new());
    let stats_failed = || Err(Status::unavailable("statistics lookup failed"));
    let analyzed = [("kort", Ok(Some("kort"))), ("court", Ok(Some("court")))];
    // The scan for "kort" used prefix "c", so it covers "court": the
    // failed lookup is not needed and the merge succeeds.
    let covered_union: DictionaryUnion = [("court".to_string(), (4, 2))].into_iter().collect();
    let prefixes = ["c".to_string()];
    let unions = [covered_union];
    let ctx = SpellcheckMerge {
        scan_prefixes: &prefixes,
        unions: &unions,
        limit: 5,
        always: false,
    };
    let mut out = [slot("kort", 0)];
    let prep = prepared(vec![edit("kort", "court")], &analyzed, stats_failed());
    coord.merge_spellcheck(&mut out, &ctx, Some(prep)).unwrap();
    assert_eq!(out[0].candidates[0].term, "court");
    // A prefix "k" scan does not cover "court": now the lookup is needed
    // and its error is the request's.
    let prefixes = ["k".to_string()];
    let unions = [DictionaryUnion::new()];
    let ctx = SpellcheckMerge {
        scan_prefixes: &prefixes,
        unions: &unions,
        limit: 5,
        always: false,
    };
    let mut out = [slot("kort", 0)];
    let prep = prepared(vec![edit("kort", "court")], &analyzed, stats_failed());
    let err = coord
        .merge_spellcheck(&mut out, &ctx, Some(prep))
        .unwrap_err();
    assert_eq!(err.message(), "statistics lookup failed");
    // No edit resolves (the slot is indexed): the lookup error is unused.
    let mut out = [slot("kort", 2)];
    let prep = prepared(vec![edit("kort", "court")], &analyzed, stats_failed());
    coord.merge_spellcheck(&mut out, &ctx, Some(prep)).unwrap();
    assert!(out[0].candidates.is_empty());
}

fn error_of(result: Result<Vec<ResolvedEdit>, Status>) -> Status {
    match result {
        Err(status) => status,
        Ok(resolved) => panic!("expected an error, got {} resolved edits", resolved.len()),
    }
}
