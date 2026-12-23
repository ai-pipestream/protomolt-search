//! Merge-base rule for function length: the branch adds or changes no
//! function over [`FN_LINES`] lines.
//!
//! The ceilings of `code_hygiene.rs` hold for `src/` and `crates/` at all
//! times, with test functions allowed more. This rule holds for every Rust
//! file of the package, `tests/`, `examples/` and `benchmarks/` included, and
//! for test functions at the same limit as the rest, but only for what the
//! branch touched: a function over the limit in a file the branch added or
//! modified is reported unless a function of the same name and the same text,
//! in a file the branch modified or deleted, was there at the merge base.
//!
//! Text is compared line by line with the indentation trimmed, so a function
//! moved to another file or into a module, as when a file is split, passes
//! unchanged. Any other edit to a long function, a rename included, is a
//! change: split the function while you are in it.
//! The working tree is compared, as for the rustdoc rule; a file git does not
//! track yet is not seen, so `git add` a new file before running the suite.

use std::path::{Path, PathBuf};

use crate::analyzer::analyze_source;
use crate::merge_base::{find_base, git, note, requested_base};
use crate::ratchet::DEFAULT_FN_LINES;
use crate::scan::read_utf8;

/// The longest a function the branch adds or changes may be.
pub(crate) const FN_LINES: usize = DEFAULT_FN_LINES;

/// A named exception, `(path, function, lines)`: requiring each vector read
/// to name its embedding model changed these long functions by that field
/// alone. Each may be changed up to the listed length, its length with the
/// model lines, but only on the branch that adds this list: once the merge
/// base holds it ([`exceptions_expired`]), the list grants nothing, so it
/// cannot cover later growth. Delete the list when its functions are
/// split. Never add an entry for another reason.
const MODEL_FIELD_EXCEPTIONS: &[(&str, &str, usize)] = &[
    ("examples/ab.rs", "main", 315),
    ("examples/cluster_sweep.rs", "main", 142),
    ("examples/console_demo.rs", "main", 138),
    ("examples/court_ingest.rs", "main", 325),
    ("examples/court_ingest.rs", "run_remote", 447),
    ("examples/court_query.rs", "main", 108),
    ("examples/court_verify.rs", "main", 98),
    ("examples/fleet_boolean.rs", "main", 135),
    ("examples/floor_stats.rs", "main", 103),
    ("examples/fp32_recall.rs", "main", 119),
    ("examples/hit_text.rs", "main", 153),
    ("examples/hnsw_fleet_bench.rs", "run_sweep", 240),
    ("examples/leg_latency.rs", "main", 146),
    ("examples/opensearch_challenge.rs", "one_protomolt", 100),
    ("examples/opensearch_challenge.rs", "rerank_protomolt", 189),
    ("examples/shard_timings.rs", "main", 154),
    ("examples/tei_rerank.rs", "main", 335),
    ("examples/v7_verify.rs", "main", 656),
    ("examples/wiki_shakedown.rs", "main", 183),
    ("tests/boolean_pushdown.rs", "uneven_fleet", 88),
    ("tests/clustered_turbovec.rs", "embedded_in_process_and_external_transports_are_bit_exact", 557),
    ("tests/collapse.rs", "collapse_returns_distinct_parents_and_matches_reference", 160),
    ("tests/compaction/block_sealing_and_summaries.rs", "a_plain_seal_records_column_summaries", 82),
    ("tests/compaction/block_sealing_and_summaries.rs", "blocks_seal_with_their_vectors_and_documents_first_is_refused_by_name", 113),
    ("tests/compaction/observer.rs", "observe", 242),
    ("tests/compaction/refusals_and_concurrency.rs", "refusals_name_the_cause_and_a_dry_run_writes_nothing", 111),
    ("tests/compaction_from_segments.rs", "observe", 111),
    ("tests/compaction_from_segments.rs", "walless_compaction_refusals_name_the_cause", 209),
    ("tests/decomposed.rs", "start_fixture", 89),
    ("tests/document_staging.rs", "embedded_owner_publishes_and_recovers_through_the_real_search_path", 87),
    ("tests/embedded.rs", "local_cluster_matches_network_service_and_streams_completion", 111),
    ("tests/embedder_loop.rs", "embed_ingest_hybrid_loop", 131),
    ("tests/explain.rs", "the_scorer_and_a_window_boost_wrap_the_selection_tree", 114),
    ("tests/hnsw/multi_shard_floor_pruning.rs", "floor_prune_multi_shard_prunes_cold_shard_handles_underfilled_and_dedupes_stream", 289),
    ("tests/hnsw/stream_certificates_and_identities.rs", "every_shard_scans_to_its_own_end_and_the_top_hit_resolves_its_identity", 172),
    ("tests/hnsw/tail_and_patience.rs", "unsealed_tail_enumerates_until_flushed", 93),
    ("tests/hnsw_lifecycle/compaction_columns.rs", "compaction_merges_segments_and_rebuilds_facet_and_number_rows_fresh", 291),
    ("tests/hnsw_lifecycle/compaction_recovery.rs", "compaction_rebuilds_the_graph_and_an_interrupted_publication_rolls_back", 150),
    ("tests/hybrid/leg_gating_and_fallback.rs", "leg_disabling_and_vector_floor", 183),
    ("tests/hybrid/score_blend_and_boost.rs", "boost_rescore_reorders_the_window", 148),
    ("tests/mapped_ingest/chunked_opinions.rs", "chunked_ingest_denormalizes_and_collapses", 119),
    ("tests/mapped_ingest/planes_and_refusals.rs", "mapped_ingest_lands_on_every_plane", 126),
    ("tests/maturity.rs", "pooled_channel_reconnects_after_node_restart", 85),
    ("tests/metrics.rs", "coordinator_routes_and_streaming_phases_move", 132),
    ("tests/multi_field_wire.rs", "shard_legs_bm25_params_reach_scoring", 96),
    ("tests/mutations.rs", "assert_visible", 88),
    ("tests/mutations.rs", "delete_and_append_then_replace_are_consistent_across_read_paths", 231),
    ("tests/mutations.rs", "descending_deletes_and_replacement_stay_hidden_after_reopen", 168),
    ("tests/query_analysis_identity.rs", "every_internal_lexical_route_checks_the_indexed_analysis", 124),
    ("tests/query_analysis_identity.rs", "new_at", 88),
    ("tests/query_analysis_identity.rs", "public_queries_carry_identity_through_scoring_sorting_boosts_and_membership", 122),
    ("tests/query_api/composites_and_validation.rs", "composites_execute_their_fusion_modes", 88),
    ("tests/query_api/leaves_and_dense_modes.rs", "fp32_mode_reranks_a_persisted_mmap_candidate_pool", 196),
    ("tests/relay/fetches_and_bitmaps.rs", "bitmaps_through_a_relay_lie_over_the_children_and_refuse_a_gap", 146),
    ("tests/relay/map_moves_and_route_health.rs", "a_map_move_refuses_the_decisions_pinned_under_the_older_map", 169),
    ("tests/relay/unary_cascade_and_boolean.rs", "unary_vector_search_through_relays_equals_the_flat_fanout", 96),
    ("tests/relay/vector_streaming_and_stats.rs", "one_and_two_relay_levels_equal_the_flat_fanout_bitwise", 110),
    ("tests/relay/vector_streaming_and_stats.rs", "term_stats_through_a_relay_equal_the_flat_sum_and_the_token_translates", 138),
    ("tests/review_adversarial.rs", "single_pass_dense_and_hybrid_rerank_emit_snippets_with_zero_get_documents_rpcs_and_honor_grpc_timeout", 99),
    ("tests/segment_pruning.rs", "facets_aggregation_browse_and_the_stream_report_the_counts", 135),
    ("tests/snapshot_repository.rs", "install_from_directory_equals_the_source_and_refuses_tampering", 170),
    ("tests/stats_incarnation.rs", "every_lexical_scoring_route_rejects_another_lifetime", 110),
    ("tests/stream_collapse.rs", "document_mode_matches_bidi_collapse_and_retrieves_chunk_groups", 97),
    ("tests/stream_collapse.rs", "start_shard", 84),
    ("tests/turboembed_query.rs", "mapped_surface_lexicon_and_contextual_spellchecker_serve_suggest_and_term_suggest", 111),
    ("tests/turboembed_query.rs", "multi_word_query_synonyms_expand_contiguous_phrases_without_false_single_word_triggers", 122),
    ("tests/turboembed_query.rs", "one_pass_analyze_query_binds_structured_filters_across_lexical_dense_and_composite", 211),
    ("tests/turboembed_query.rs", "quantized_u8_and_u16_splade_128_doc_block_max_matches_exhaustive_oracle_and_skips_blocks", 209),
    ("tests/turboembed_rerank_ops/stage2.rs", "stage2_rerank_and_highlight_reorders_dense_and_composite_and_composes_lineage_offsets", 233),
    ("tests/vector_backend.rs", "a_fleet_calibrated_two_ways_is_refused_before_a_shard_is_asked", 129),
    ("tests/vector_field_reads.rs", "node_vector_reads_bind_fields_filter_before_scoring_and_fence_even_empty_results", 253),
    ("tests/vector_scan_views.rs", "fixture", 124),
    ("tests/vector_scan_views.rs", "relay_read_routes_preserve_scoped_receipts_through_two_levels", 243),
];

/// This file, as the changed-file listing names it.
const THIS_FILE: &str = "tests/code_hygiene/long_fns.rs";

/// The text that marks [`MODEL_FIELD_EXCEPTIONS`] in a version of this file.
const EXCEPTIONS_MARKER: &str = "const MODEL_FIELD_EXCEPTIONS";

/// Whether the merge base already holds [`MODEL_FIELD_EXCEPTIONS`]. When
/// this file is unchanged since the base, the base holds the same list;
/// when it changed, the base version says.
pub(crate) fn exceptions_expired(changes: &Changes) -> bool {
    match changes.base.iter().find(|v| v.path == THIS_FILE) {
        Some(base) => base.src.contains(EXCEPTIONS_MARKER),
        None => !changes.head.iter().any(|v| v.path == THIS_FILE),
    }
}

/// Whether [`MODEL_FIELD_EXCEPTIONS`] covers `name` in `path` at `len` lines.
fn model_field_exception(path: &str, name: &str, len: usize) -> bool {
    MODEL_FIELD_EXCEPTIONS
        .iter()
        .any(|(p, n, max)| *p == path && *n == name && len <= *max)
}

/// One version of a changed Rust file.
pub(crate) struct Version {
    pub(crate) path: String,
    pub(crate) src: String,
}

/// The changed Rust files: their versions at the base (modified or deleted
/// files) and in the working tree (added or modified files).
#[derive(Default)]
pub(crate) struct Changes {
    pub(crate) base: Vec<Version>,
    pub(crate) head: Vec<Version>,
}

/// One changed file: its path at the base and now, `None` for the side it
/// lacks (the base of an added file, the head of a deleted one).
pub(crate) type Entry = (Option<String>, Option<String>);

/// The entries of a `git diff --name-status -z --no-renames` listing. Any
/// status but `A`, `D`, `M` and `T`, a rename above all, is an error rather
/// than a file skipped.
pub(crate) fn entries(listing: &str) -> Result<Vec<Entry>, String> {
    let mut fields = listing.split('\0').filter(|field| !field.is_empty());
    let mut out = Vec::new();
    while let Some(status) = fields.next() {
        let path = fields.next().map(str::to_string);
        let Some(path) = path else {
            return Err(format!("git diff listed `{status}` with no path"));
        };
        match status {
            "A" => out.push((None, Some(path))),
            "D" => out.push((Some(path), None)),
            "M" | "T" => out.push((Some(path.clone()), Some(path))),
            _ => return Err(format!("git diff listed `{status}` for {path}")),
        }
    }
    Ok(out)
}

/// The Rust files that differ between `base` and the working tree of `root`.
pub(crate) fn changes_since(root: &Path, base: &str) -> Result<Changes, String> {
    let listing = git(
        root,
        &[
            "diff",
            "--name-status",
            "-z",
            "--no-renames",
            "--relative",
            base,
            "--",
            "*.rs",
        ],
    )?;
    let mut changes = Changes::default();
    for (old, new) in entries(&listing)? {
        if let Some(old) = old {
            let src = git(root, &["show", &format!("{base}:./{old}")])?;
            changes.base.push(Version { path: old, src });
        }
        if let Some(new) = new {
            let src = read_utf8(&root.join(&new));
            changes.head.push(Version { path: new, src });
        }
    }
    Ok(changes)
}

/// `(name, text, lines, line)` of every function of `version` longer than
/// `over` lines, its text trimmed line by line.
fn functions(version: &Version, over: usize) -> Vec<(String, String, usize, usize)> {
    let lines: Vec<&str> = version.src.lines().collect();
    let mut out = Vec::new();
    for func in analyze_source(&version.path, &version.src).functions {
        let Some(len) = func.lines.filter(|len| *len > over) else {
            continue;
        };
        let start = func.line.saturating_sub(1).min(lines.len());
        let end = (start + len).min(lines.len());
        let text: Vec<&str> = lines[start..end].iter().map(|l| l.trim()).collect();
        out.push((func.name, text.join("\n"), len, func.line));
    }
    out
}

/// Every function over [`FN_LINES`] in `changes.head` that `changes.base`
/// does not hold with the same name and text. Each base function vouches for
/// one head function.
pub(crate) fn long_changed_functions(changes: &Changes) -> Vec<String> {
    let mut before: Vec<(String, String)> = Vec::new();
    for version in &changes.base {
        let found = functions(version, FN_LINES);
        before.extend(found.into_iter().map(|(name, text, ..)| (name, text)));
    }
    let excepted = !exceptions_expired(changes);
    let mut out = Vec::new();
    for version in &changes.head {
        for (name, text, len, line) in functions(version, FN_LINES) {
            let same = before.iter().position(|(n, t)| *n == name && *t == text);
            match same {
                Some(at) => drop(before.swap_remove(at)),
                None if excepted && model_field_exception(&version.path, &name, len) => {}
                None => out.push(format!(
                    "{}:{line} `{name}` is {len}L and new or changed",
                    version.path
                )),
            }
        }
    }
    out
}

#[test]
fn no_function_over_the_limit_is_added_or_changed_since_the_merge_base() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let (given, required) = requested_base();
    let base = match find_base(&root, given.as_deref(), required) {
        Ok(Some(base)) => base,
        Ok(None) => {
            return note("not a git checkout: function length was not compared with a merge base");
        }
        Err(why) => panic!("cannot compare function length with the merge base: {why}"),
    };
    let changes = changes_since(&root, &base)
        .unwrap_or_else(|why| panic!("cannot list the changes since {base}: {why}"));
    let failures = long_changed_functions(&changes);
    assert!(
        failures.is_empty(),
        "functions over {FN_LINES} lines added or changed since {base}; split them:\n  {}",
        failures.join("\n  ")
    );
}
