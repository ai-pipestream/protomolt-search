//! A named exception to `oversized.rs`: the lines the embedding model
//! requirement added to listed files. Requiring each vector read to name
//! its embedding model put one field, or one constructor argument, into
//! these files, and those lines alone raise their allowance here. Splitting
//! the files is tracked in the issue tracker; drop an entry once its file
//! is split. Never add an entry for another reason, and never raise one:
//! `code_hygiene` holds this list to its merge base the way it holds
//! `oversized.rs`.

/// `(path relative to the package root, lines added)`, sorted by path. Each
/// path is also in `oversized.rs`, whose allowance this adds to.
pub(crate) const MODEL_FIELD_RAISES: &[(&str, usize)] = &[
    ("examples/ab.rs", 4),
    ("examples/cluster_sweep.rs", 10),
    ("examples/court_ingest.rs", 13),
    ("examples/exact_rerank_scale.rs", 1),
    ("examples/hnsw_fleet_bench.rs", 3),
    ("examples/opensearch_challenge.rs", 4),
    ("examples/tei_rerank.rs", 4),
    ("examples/v7_verify.rs", 5),
    ("tests/boolean_pushdown.rs", 1),
    ("tests/clustered_turbovec.rs", 40),
    ("tests/dense_quality.rs", 6),
    ("tests/diagnostics.rs", 1),
    ("tests/document_staging.rs", 2),
    ("tests/embedded.rs", 1),
    ("tests/explain.rs", 2),
    ("tests/ltr.rs", 2),
    ("tests/multi_field_wire.rs", 3),
    ("tests/replay_from_segments.rs", 2),
    ("tests/replica_bootstrap.rs", 1),
    ("tests/review_adversarial.rs", 3),
    ("tests/segment_layout.rs", 1),
    ("tests/segment_pruning.rs", 1),
    ("tests/snapshot_repository.rs", 2),
    ("tests/stats_incarnation.rs", 2),
];
