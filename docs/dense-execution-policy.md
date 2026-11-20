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
3. A point qualifies when its `k`, selectivity band, output precision and
   execution shape (`STREAMING` when the coordinator streams dense search)
   match the request exactly, a named `selection_k` equals its `candidates`,
   and its `measured_recall_ppm` meets `target_recall_ppm`. Among
   qualifying points the fewest candidates wins, then `FAST` before
   `BALANCED`. Nothing is interpolated; evidence never transfers across a
   changed precision, routing or shape.
4. The live provider must serve every regime the point was measured under
   (a graph walk, staged bit-plane selection, an enumerate threshold,
   patience, the selection precision); otherwise the request is refused.
5. The plan runs at the point's depth and controls, with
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
