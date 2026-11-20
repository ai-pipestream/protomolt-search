# Dense execution policy

`DENSE_EXECUTION_MODE_AUTO` selects an approximate technique only through
measured evidence: a version-2 policy, bound to one provider, score space,
corpus generation and execution shape, that names the request keys at which
an approximate technique met the policy's recall target against the
exhaustive selection. Without a qualifying point AUTO runs the exhaustive
technique at the requested precision and reports why in
`dense_execution.fallback_reason`. Explicit `BALANCED` and `FAST` never
consult a policy: they run versioned built-in presets and report
`policy_qualified = false` with no measured-recall claim
([Query API](query-api.md#dense-execution-contract)).

## The policy document

A coordinator loads one policy with `--dense-execution-policy=<path>` (or
`dense_execution_policy` in the config file). The file is a binary
`DenseExecutionPolicyDocument` protobuf (`search.proto`), fingerprinted by
SHA-256 of its bytes and written atomically (temporary file, fsync, rename).
Loading is strict and fails the coordinator by name:

- `format_version` must be `2`; the version-1 TOML schema is not read.
- `policy_id`, `embedding_model`, `provider_backend` and
  `scoring_fingerprint` are non-empty and carry no surrounding whitespace;
  `corpus_version` is a 64-digit lowercase hex digest; `corpus_rows`,
  `dimensions` and `measured_queries` are positive; `target_recall_ppm` is
  in `1..=1000000`.
- Every point names `mode` (`BALANCED` or `FAST`), `technique`
  (`HNSW_WALK` or `BITPLANE_STAGED`), `selection_precision` and
  `output_precision` (`FP32` or `QUANTIZED`), the measured
  `filter_strategy` (`SPEED` or `ENUMERATE_SMALL`) and `shape` (`UNARY` or
  `STREAMING`), a positive `k` at most `candidates`, `candidates` at most
  `corpus_rows`, a selectivity band inside `1..=1000000` ppm, and a
  `measured_recall_ppm` in `1..=1000000`.
- Control pairs are set together (`patience_saturation_ppm` with
  `patience_hops`; `floor_greediness_ppm` with `floor_clamp_min`), within
  range; `enumerate_max_rows` is in `1..=corpus_rows`. Two points with the
  same `k`, depth, mode, output precision and shape must have disjoint
  selectivity bands.
- Every point carries both techniques' measured latency
  (`approximate_p50_us`/`p99_us`, `exhaustive_p50_us`/`p99_us`, and QPS),
  and the document names the measured hardware (`hardware_fingerprint` and
  the one `host` profile every shard shares).

`corpus_version` is SHA-256 over every shard's statistics epoch and
incarnation in shard order, read with a version-only `TermStats` from the
primaries. A shard advances its epoch on every write, delete, replacement
and published rebuild or compaction, and draws a new incarnation when it
reopens, so recall measured on one corpus state never qualifies another,
even at the same row count. This fails closed by design: a corpus taking
writes, or a fleet whose shards restarted, runs AUTO exhaustively until the
policy is measured again, and a primary whose version cannot be read is a
drift too.

## How AUTO resolves

1. The policy's identity (provider kind, scoring fingerprint, corpus
   version, corpus generation and row count, dimensions) must equal the
   live fleet's. A policy that drifted from the fleet fails closed: AUTO
   runs the exhaustive technique, names the drifted field in
   `fallback_reason`, logs a warning and increments
   `turbovec_dense_policy_drift_total`. A provider without an exhaustive
   technique refuses, naming the drift.
2. The coordinator measures the live filter selectivity of the request's
   filters under the caller's authority view (1,000,000 ppm unfiltered).
3. The policy's `hardware_fingerprint` must equal the live fleet's: the
   fingerprint of the one host profile every shard reports in
   `GetVectorBackend` (CPU model, or on aarch64 Linux the CPU implementer,
   part and variant; the runtime SIMD features; logical cores). The shard
   count is not part of it, so adding a homogeneous replica keeps the
   policy. Other hardware, mixed hosts, or a relay whose children differ
   (it then reports no profile) fail closed like a drifted identity: AUTO
   runs the exhaustive technique, names `hardware_fingerprint`, logs a
   warning and counts the drift until `optimize()` runs on this fleet.
4. A point qualifies when its `k`, selectivity band, output precision and
   execution shape (`STREAMING` when the coordinator streams dense search)
   match the request exactly, a named `selection_k` equals its `candidates`,
   its `measured_recall_ppm` meets `target_recall_ppm`, **and** its
   approximate technique measured faster than the exhaustive one
   (`approximate_p50_us < exhaustive_p50_us`). Among qualifying points the
   fastest p50 wins, then the fewest candidates, then `FAST`. Nothing is
   interpolated; evidence never transfers across a changed precision,
   routing, shape or hardware.
5. The live provider must serve every regime the point was measured under
   (a graph walk, staged bit-plane selection, an enumerate threshold,
   patience, the selection precision); otherwise the request is refused.
6. The plan runs at the point's depth and controls, with
   `policy_qualified = true`, `policy_id`, `policy_fingerprint`,
   `policy_point`, `filter_selectivity_ppm` and
   `evidence_scope = SELECTIVITY_BAND_BENCHMARK`. Coverage stays
   `CANDIDATE_SET`; the recall evidence applies to the dense candidates at
   `k`, not to a document aggregate.

A request without a qualifying point runs the exhaustive technique (a
quantized scan, an FP32 sidecar scan, or pinned enumeration) and discloses
the reason; on a provider without an exhaustive technique it refuses.

## Staged bit-plane selection

An owned embedded TurboVec image of at least 32,768 rows on a host whose
kernels read bit planes (aarch64, or x86-64 with AVX-512 VBMI and VNNI)
advertises `staged_top_k`. `BALANCED` there selects by staged top-k
(`BITPLANE_STAGED`, preset `bitplane-balanced-v1`) instead of disclosing an
exhaustive fallback, and an FP32 `BALANCED` leaf rescores the staged pool.
Staged selection is a unary technique: a streaming coordinator does not
offer it, and a node refuses it on the streaming route.

## optimize()

`SearchService.OptimizeDensePolicy` (Admin; `examples/dense_optimize.rs` is
the CLI) measures the fleet it runs on and produces the policy:

- **Sample.** The request supplies sample query vectors at the fleet's
  dimension.
- **Fleet.** Every shard must report the same host profile; mixed or
  unprofiled shards, including a relay that hides them, refuse the sweep.
  One sweep runs per coordinator at a time; a second is refused with
  `ABORTED`.
- **Sweep.** For each `k` band (default 10, 100, 1,000 and 10,000; the
  requested bands are deduplicated, and none fitting the corpus and
  `--max-k` is `INVALID_ARGUMENT`) the exhaustive technique runs every
  sample query, giving the truth and the exhaustive latency. Each
  approximate technique the fleet serves (an HNSW `BALANCED` walk, an HNSW
  `FAST` walk with patience, TurboVec staged bit-plane selection) then runs
  at depths `k`, `2k`, `4k` and `8k`. Both sides of a comparison take the
  same route: native cells and their truth run as direct `Search` plans,
  whose controls the coordinator resolves to that technique or refuses, and
  whose truth must show every consulted shard unwalked; on a quantized
  provider, FP32 cells and their truth run as `BALANCED` and `EXHAUSTIVE`
  Query plans, wherever the fleet can certify the FP32 truth. A cell records
  the worst sample query's recall and both techniques' p50/p99 latency and
  QPS. Per-request AUTO overhead (the version probe and the selectivity
  measurement) is not part of either timing.
- **Bound.** `max_runtime_ms` is required and bounds every query, not only
  the gaps between them: a query still running at the bound is abandoned,
  cells unfinished at the bound are not written, and the response says the
  sweep was truncated. The run time is reported as `elapsed_ms`.
- **Guard.** The fleet's identity and host profile are read again after the
  sweep. If a write, a compaction or a host change moved them, the evidence
  is discarded with `ABORTED` and nothing is installed.
- **Install.** With `install`, the coordinator writes the policy atomically
  to its `--dense-execution-policy` path through a temporary file unique to
  that write (the previous file stays until the new one is complete), one
  install at a time, and serves it to every request that starts
  afterwards. Without a configured path, install is refused before the
  sweep; the CLI still writes the returned document with `--out`.

The first delivery measures the unfiltered band; filtered selectivity bands
and fitting `enumerate_max_rows`, visit budgets and patience values per
cell remain follow-ups, and a point that needs them is not produced.
