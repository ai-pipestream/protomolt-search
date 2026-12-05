use std::fs;
use std::path::Path;

const CASES: &[(&str, &str, &str)] = &[
    (
        "src/node/shard/bm25_shard/mod.rs",
        "fn binding(",
        "The mapped-plan binding",
    ),
    (
        "src/node/shard/bm25_shard/mod.rs",
        "fn analysis_fingerprint(",
        "analyzer fingerprint",
    ),
    (
        "src/node/shard/columns.rs",
        "struct EmptyColumns",
        "Declared families on a node",
    ),
    (
        "src/node/shard/columns.rs",
        "struct ShardNumericRead",
        "score-chain evaluation",
    ),
    (
        "src/node/shard/columns.rs",
        "fn projected_value(",
        "Render one evaluated projection",
    ),
    (
        "src/node/shard/filters/mod.rs",
        "fn resolve_shard_filters(",
        "Resolve a request's filters",
    ),
    (
        "src/node/storage/paths.rs",
        "fn segments_root(",
        "The segment catalog root",
    ),
    (
        "src/node/storage/wal.rs",
        "fn wal_manifest(",
        "Build the manifest",
    ),
    (
        "src/node/storage/seal.rs",
        "struct SealPlan",
        "What a seal in flight writes",
    ),
    (
        "src/node/service/mod.rs",
        "struct NodeServiceImpl",
        "The shard-owner gRPC service",
    ),
    (
        "src/node/scan/mod.rs",
        "struct ScanOutcome",
        "One completed shard scan",
    ),
    (
        "src/node/scan/mod.rs",
        "struct ScanJob",
        "One shard scan queued",
    ),
    (
        "src/node/service/mod.rs",
        "fn knobs(",
        "The knobs this node reads",
    ),
    (
        "src/node/service/mod.rs",
        "fn into_server(",
        "Build the tonic server",
    ),
    (
        "src/node/service/mod.rs",
        "fn metrics_provider(",
        "A metrics gauge sampler",
    ),
    (
        "src/node/service/mod.rs",
        "fn fresh_index(",
        "A new provider image",
    ),
    (
        "src/node/storage/seal_flush.rs",
        "fn flush_index(",
        "Persist the index",
    ),
    (
        "src/node/lexical/bm25/fused.rs",
        "fn bm25_query_fused(",
        "Score fused fields",
    ),
    (
        "src/node/lexical/hybrid.rs",
        "fn compute_legs(",
        "Compute both raw legs",
    ),
    (
        "src/node/ingest/materialize/phrases.rs",
        "fn admit_collection(",
        "Admit a write only",
    ),
    (
        "src/node/ingest/materialize/proximity.rs",
        "fn materialize_proximity(",
        "Derive token-position and bigram proximity",
    ),
    (
        "src/coordinator/aggregate_plan/mod.rs",
        "struct FetchedValues",
        "The evaluated values",
    ),
    (
        "src/coordinator/aggregate_plan/facets.rs",
        "fn merge_column_stats(",
        "Merge per-shard column stats",
    ),
    (
        "src/coordinator/mod.rs",
        "const DEFAULT_MAX_DISTINCT",
        "distinct-value cap",
    ),
    (
        "src/coordinator/aggregate_plan/compile.rs",
        "struct CompiledAggregate",
        "The compiled aggregate request",
    ),
    (
        "src/coordinator/suggest.rs",
        "const DEFAULT_PREFIX_EXPANSIONS",
        "Default expansion cap",
    ),
    (
        "src/coordinator/lexical_stats.rs",
        "struct FusedGlobals",
        "Merged global stats",
    ),
    (
        "src/coordinator/suggest.rs",
        "const DEFAULT_TERM_SUGGEST_LIMIT",
        "Candidates per term",
    ),
    (
        "src/coordinator/suggest.rs",
        "const DEFAULT_SUGGEST_LIMIT",
        "Suggestions a `Suggest` request",
    ),
    (
        "src/coordinator/builders.rs",
        "fn with_local_nodes(",
        "A coordinator over nodes",
    ),
    (
        "src/coordinator/access.rs",
        "fn connect(",
        "Dial a node across the network",
    ),
    (
        "src/coordinator/lexical_stats.rs",
        "fn expand_prefixes(",
        "Normalize each",
    ),
    (
        "src/coordinator/lexical_stats/fused.rs",
        "fn fused_stats(",
        "Per-field global stats",
    ),
    (
        "src/coordinator/browse.rs",
        "fn fanout_browse(",
        "Filter-only browse fan-out",
    ),
    (
        "src/coordinator/results.rs",
        "struct CollapseStreamResult",
        "What a document-mode streaming",
    ),
    (
        "src/coordinator/results.rs",
        "struct StreamFanoutResult",
        "Result of",
    ),
    (
        "src/postings/reader/mod.rs",
        "struct FieldSlice",
        "Per-field read state",
    ),
    (
        "src/postings/reader/mod.rs",
        "struct Bm25Reader",
        "A memory-mapped",
    ),
    (
        "src/analyzer/spec.rs",
        "fn normalize_prefix(",
        "Normalize a term prefix",
    ),
    (
        "src/analyzer/pool.rs",
        "fn shared_channel(",
        "analysis channel",
    ),
    (
        "src/analyzer/batch.rs",
        "type SessionGroup",
        "One batch session's key",
    ),
    (
        "src/analyzer/batch.rs",
        "fn analyze_batch_streams(",
        "striped across",
    ),
    (
        "src/config/types.rs",
        "struct CollectionConfig",
        "One collection's dataset settings",
    ),
    (
        "src/config/file.rs",
        "struct FileConfig",
        "Raw TOML file shape",
    ),
    (
        "src/config/file.rs",
        "fn read_file_config(",
        "The config file at the bottom",
    ),
    (
        "src/config/parse.rs",
        "pub fn parse(",
        "Parse configuration from process args",
    ),
    (
        "src/wal/append.rs",
        "fn append_to_bucket(",
        "Append `op` to `bucket`",
    ),
    ("src/wal/append.rs", "pub fn append(", "Append one record"),
    (
        "src/collections/search_set.rs",
        "pub fn diagnostics(",
        "The diagnostics service",
    ),
    (
        "src/collections/search_set.rs",
        "fn verify_membership(",
        "Ask every node",
    ),
    (
        "src/document_catalog/managed/adapter/mod.rs",
        "enum Acceptance",
        "What [`ActiveManagedCatalog::accept`] returns",
    ),
    (
        "src/document_catalog/managed/adapter/mod.rs",
        "struct ActiveManagedCatalog",
        "A managed source activated",
    ),
    (
        "src/embedded/mod.rs",
        "fn shard_client(",
        "The in-process link",
    ),
    ("src/live_docs.rs", "pub fn slice(", "The bitmap of slots"),
    (
        "src/live_docs.rs",
        "pub fn delete(",
        "Idempotently tombstone",
    ),
    (
        "src/node_agent/split/mod.rs",
        "fn execute_split(",
        "`SPLIT_SHARD`",
    ),
    (
        "src/node_agent/copy.rs",
        "fn execute_drop(",
        "`DROP_REPLICA`",
    ),
    (
        "src/relay/merge_lexical.rs",
        "fn merge_boolean_responses(",
        "The ranked union",
    ),
    (
        "src/relay/merge_lexical.rs",
        "fn merge_bm25_responses(",
        "The children's terminal responses",
    ),
    (
        "src/source_authority/admission.rs",
        "struct AdmissionLease",
        "The validity interval",
    ),
    (
        "src/source_authority/admission.rs",
        "struct SourceAdmission",
        "One admission acquisition",
    ),
];

#[test]
fn rustdoc_stays_with_its_subject() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut failures = Vec::new();
    for (file, declaration, expected_doc) in CASES {
        let source = fs::read_to_string(root.join(file))
            .unwrap_or_else(|error| panic!("read {file}: {error}"));
        let Some(offset) = source.find(declaration) else {
            failures.push(format!("{declaration} not found in {file}"));
            continue;
        };
        let docs = attached_rustdoc(&source[..offset]);
        if !docs.contains(expected_doc) {
            failures.push(format!(
                "{declaration} in {file} has incorrect attached rustdoc:\n{docs}"
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

fn attached_rustdoc(prefix: &str) -> String {
    let mut lines: Vec<&str> = prefix.lines().collect();
    if lines.last().is_some_and(|line| {
        let line = line.trim_start();
        !line.is_empty() && !line.starts_with("///") && !line.starts_with("#[")
    }) {
        lines.pop();
    }
    while lines.last().is_some_and(|line| {
        let line = line.trim();
        line.is_empty() || line.starts_with("#[")
    }) {
        lines.pop();
    }

    let mut docs = Vec::new();
    while lines
        .last()
        .is_some_and(|line| line.trim_start().starts_with("///"))
    {
        docs.push(lines.pop().expect("checked above"));
    }
    docs.reverse();
    docs.join("\n")
}
