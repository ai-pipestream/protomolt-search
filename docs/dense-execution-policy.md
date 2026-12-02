# Dense execution policy

`DENSE_EXECUTION_MODE_AUTO` selects an approximate technique only through
measured evidence: a version-2 policy, bound to one provider, score space,
corpus generation and execution shape, that names the request keys at which
an approximate technique met the policy's recall target against the
exhaustive selection. Without a qualifying point `AUTO` runs the exhaustive
technique at the requested precision and reports why in
`dense_execution.fallback_reason`. Explicit `BALANCED` and `FAST` never
consult a policy: they run versioned built-in presets and report
`policy_qualified = false` with no measured-recall claim
([Query API](query-api.md#dense-execution-contract)).

## The policy document

A coordinator loads one policy with `--dense-execution-policy=<path>` (or
`dense_execution_policy` in the config file, globally or per collection). The
file is a binary `DenseExecutionPolicyDocument` protobuf (`search.proto`),
fingerprinted by SHA-256 of its bytes and persisted atomically via
`OpenOptions::create_new` on a unique `.tmp.<pid>.<seq>` file, `sync_all`,
`rename`, and a mandatory parent-directory `sync_all`. Loading is strict and
fails startup by name:

- `format_version` must be `2`; the version-1 TOML schema is refused at load.
- The file is exactly the bytes this version writes for the document. A file
  carrying any other field (a control an earlier build put on a point, say)
  is refused, never loaded with that field dropped.
- `policy_id`, `embedding_model`, `provider_backend`,
  `scoring_fingerprint` and `corpus_fingerprint` are non-empty (after
  trimming); `corpus_rows`, `dimensions` and `measured_queries` are positive;
  `deleted_docs <= corpus_rows`; `target_recall_ppm` is in `1..=1000000`.
- Every point names `mode` (`BALANCED` or `FAST`), `technique`
  (`HNSW_WALK` or `BITPLANE_STAGED`), `selection_precision` and
  `output_precision` (`FP32` or `QUANTIZED`), `filter_strategy` (`SPEED` or
  `ENUMERATE_SMALL` on `HNSW_WALK`; `DEFAULT` on `BITPLANE_STAGED`), and
  `shape` (`UNARY` or `STREAMING`, with `BITPLANE_STAGED` restricted to
  `UNARY` and to `QUANTIZED` selection), plus
  `1 <= k <= candidates <= corpus_rows`, a selectivity band inside
  `1..=1000000` ppm, and `measured_recall_ppm` in `1..=1000000`.
- Filtered `HNSW_WALK` points under `ENUMERATE_SMALL` pin
  `enumerate_max_rows <= corpus_rows`; unfiltered points leave
  `enumerate_max_rows` unset, and `BITPLANE_STAGED` points forbid
  `enumerate_max_rows` and patience. `patience_saturation_ppm` and
  `patience_hops` are set together, within range. No two points share an
  exact measurement cell, and distinct selectivity bands for the same
  `(k, output_precision, shape)` do not overlap.
- A point carries no finish window and no shared-floor clamp
  (`finish_settle_us`, `floor_greediness_ppm` and `floor_clamp_min` are not
  fields of a point). Both make the rows a walk returns depend on when
  another shard answered, which one measured recall cannot describe.

## How AUTO resolves

1. **Live identity & restart drift.** The policy's identity (`provider_backend`,
   `scoring_fingerprint`, `corpus_generation`, `corpus_rows`, `deleted_docs`,
   `corpus_fingerprint`, and `dimensions`) is checked against the live fleet.
   `corpus_fingerprint` hashes each shard's `num_vectors`, `deleted_docs`,
   `wal_generation`, `wal_high_watermark`, `stats_epoch`, and non-empty
   per-process `stats_incarnation` (peers reporting an empty
   `stats_incarnation` fail preflight). Because `stats_incarnation` is
   generated per process start, any node or relay restart—like an append,
   tombstone, replacement, or same-row-count snapshot swap—invalidates
   installed policies and fails `AUTO` closed to `EXHAUSTIVE`, disclosing the
   drifted field in `dense_execution.fallback_reason`, incrementing
   `turbovec_dense_policy_drift_total`, and writing a warning to stderr via
   `eprintln!` until a fresh policy is generated (refusing only when the
   provider has no exhaustive technique).
2. **Routes no point measures.** Two routes never qualify a point; `AUTO`
   answers them exhaustively and names the cause in `fallback_reason`:
   - a stream with a finish window in force, from the request
     (`finish_settle_us`, `finish_deadline_us`) or the server
     (`--stream-finish-settle-us`, `--stream-finish-deadline-us`), because the
     window ends the walk on a timer;
   - a `DECOMPOSED` composite, because its dense walk opens under a floor the
     lexical leg seeds, which is not the walk a single-leaf stream measured.
3. **Compact bitmap selectivity.** On filtered or `document_visibility`-scoped
   requests, the coordinator counts `|filter ∩ vectors|` directly over
   validated per-shard compact wire bitmaps (word-by-word popcount and
   disjoint-interval bitwise AND) without materializing document ID sets
   (`1,000,000` ppm when unfiltered and unrestricted).
4. **Exact-key qualification.** A point qualifies when its `k`, selectivity
   band, output precision, and execution shape (`STREAMING` on single-leaf
   `--stream-search` scans; `UNARY` on single-leaf unary scans and
   `RRF`/`SCORE_BLEND`/`CASCADE` composite leg rounds) match the request, any
   explicit `selection_k` equals `candidates`, and
   `measured_recall_ppm >= target_recall_ppm`. Among qualifying points the
   fewest `candidates` wins, then `FAST` before `BALANCED`. Nothing is
   interpolated across keys, precisions, routings, or shapes. A single-leaf
   `AUTO` request that names a `selection_k` no point serves (none measured
   it, or the policy drifted) is answered exhaustively like any other
   unqualified request; the exhaustive answer has no candidate depth. Without
   a policy installed there is nothing for the depth to select, and naming it
   is refused as on any other mode.
5. **Live capability drift.** The live fleet must advertise every capability
   the qualifying point requires (`walks`, `staged_top_k`, `mask_enumeration`,
   `patience_early_stop`, matching native selection precision, and shard-local `FP32` sidecars for quantized `FP32`
   pools). If a required capability is no longer available (for example after
   moving to a host without bit-plane SIMD, reopening as a mapped image,
   shrinking below `32,768` rows, or disabling bit planes via environment
   gates), `AUTO` fails closed to `EXHAUSTIVE`, increments
   `turbovec_dense_policy_drift_total`, logs a warning to stderr (`eprintln!`),
   and names the lost capability in `fallback_reason`.
6. **Qualified execution & provenance.** A live-capable qualifying point runs
   at its measured `candidates` depth and controls with
   `policy_qualified = true`, `policy_id`, `policy_fingerprint`,
   `policy_point`, `filter_selectivity_ppm`, and
   `evidence_scope = SELECTIVITY_BAND_BENCHMARK`. Coverage stays
   `CANDIDATE_SET`; recall evidence applies to dense candidates at `k`, never
   to a document aggregate.

The floor the shards share (`share_floors`, on by default) does not steer a
qualified walk without patience: pruning inside the walk runs only when a
request asks for it (`floor_prune`), and no point can. A point with patience
on more than one shard keeps one dependence on timing. Once a shared floor is
live, patience starts counting only after the walk has scored its ascent gate
of rows, so the hop at which the walk stops can follow when the first floor
arrived, and `measured_recall_ppm` is then the recall of the measurement run
rather than of every run.

`clustered-turbovec` exposes no approximate policy techniques (`walks = false`,
`staged = false`); `AUTO` there serves single-leaf `FP32` exhaustively from
product-owned `FP32` sidecars and refuses uncertified quantized `AUTO`.

## Staged bit-plane selection

An owned embedded TurboVec image of at least `32,768` rows at a supported
bit-plane geometry (`2`-bit or `4`-bit storage, `dim % 32 == 0`) on a host
whose kernels read bit planes (`aarch64` with `dotprod` for 4-bit, or
`x86_64` with AVX-512 F/BW/VBMI/VNNI) advertises `staged_top_k`, latching
`TURBOVEC_NO_VECTOR_MAJOR`, `TURBOVEC_NO_VNNI`, `TURBOVEC_2BIT_PLANES`,
`TURBOVEC_4BIT_PLANES`, and `TURBOVEC_2BIT_VM8` once per process in
`OnceLock`s to match the engine. Relay coordinators intersect child backend
capabilities so mixed row counts or mapped children serve cleanly without
advertising `staged_top_k` fleet-wide.

`SegmentedProvider` starts capability folding from its live writable tail, so a
segmented shard advertises `staged_top_k` only while the writable tail itself
holds at least `32,768` eligible rows; after sealing a segment, staging stays
off until the tail regrows past `32,768` rows. Staged selection is `UNARY`
only: streaming coordinators do not advertise it, and nodes refuse it on the
streaming route.
