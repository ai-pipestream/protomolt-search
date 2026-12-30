# Dense execution policy

`DENSE_EXECUTION_MODE_AUTO` selects an approximate technique only through
measured evidence: a version-3 policy, bound to one provider, score space,
corpus generation, shard mutation state, hardware profile and execution shape,
that names the request keys at which an approximate technique met the policy's
recall target and measured faster than the exhaustive selection by a fixed
margin. Without a qualifying point `AUTO` runs the exhaustive technique at the
requested precision and reports why in `dense_execution.fallback_reason`.
Explicit `BALANCED` and `FAST` never consult a policy: they run versioned
built-in presets and report `policy_qualified = false` with no measured-recall
claim ([Query API](query-api.md#dense-execution-contract)).

## The policy document

A coordinator loads one policy with `--dense-execution-policy=<path>` (or
`dense_execution_policy` in the config file, globally or per collection). The
file is a binary `DenseExecutionPolicyDocument` protobuf (`search.proto`),
fingerprinted by SHA-256 of its bytes and persisted atomically via
`OpenOptions::create_new` on a unique `.tmp.<pid>.<seq>` file, `sync_all`,
`rename`, and a mandatory parent-directory `sync_all`. `format_version` is
`4` and requires the full field set (coordinators, relays, nodes, and policy
artifacts upgrade together). Loading
is strict and fails startup by name. A configured path with no file there
fails startup too: a coordinator told to serve a policy never starts without
one.

- `format_version` must be `4`. Earlier versions are refused at load: the
  version-1 TOML schema, version 2, which predates the speed rule below, and
  version 3, whose graph walks kept no spare candidates (`docs/hnsw.md`, "The
  beam"), so its times and recall are not those of a walk today.
  Rebuild such a file as **First policy** describes.
- The file is exactly the bytes this version writes for the document. A file
  carrying any other field (a control an earlier build put on a point, say)
  is refused, never loaded with that field dropped.
- `policy_id`, `embedding_model`, `provider_backend`,
  `scoring_fingerprint`, `corpus_fingerprint` and `hardware_fingerprint`
  are non-empty (after trimming); `corpus_rows`, `dimensions` and
  `node_count` are positive; `hosts` is non-empty and
  lists `node_count` profiled `DenseHostProfile` entries whose canonical digest
  equals `hardware_fingerprint`; `deleted_docs <= corpus_rows`;
  `target_recall_ppm` is in `1..=1000000`.
- The document states the speed rule its points serve under, and it must be
  this build's: `max_speed_ratio_ppm` is `900000` (a point's approximate p50
  is at most 90% of its exhaustive p50) and `min_measured_queries` is `64`,
  which `measured_queries` meets. A document built under another rule is
  refused, and a coordinator started with one does not start; rebuild it as
  **First policy** below describes.
- Every point names `mode` (`BALANCED` or `FAST`), `technique`
  (`HNSW_WALK` or `BITPLANE_STAGED`), `selection_precision` and
  `output_precision` (`FP32` or `QUANTIZED`), `filter_strategy` (`SPEED` or
  `ENUMERATE_SMALL` on `HNSW_WALK`; `DEFAULT` on `BITPLANE_STAGED`), and
  `shape` (`UNARY` or `STREAMING`, with `BITPLANE_STAGED` restricted to
  `UNARY` and to `QUANTIZED` selection), plus
  `1 <= k <= candidates <= corpus_rows`, a selectivity band inside
  `1..=1000000` ppm, `measured_recall_ppm` in `1..=1000000`, and both
  techniques' measured latency (`approximate_p50_us`/`p99_us`,
  `exhaustive_p50_us`/`p99_us`) and positive finite sequential QPS.
  `approximate_qps` and `exhaustive_qps` record sequential single-query rates
  (`measured_queries / sum(latency_s)`, i.e. `1 / mean_latency`), not
  concurrent multi-client saturation throughput.
- Filtered `HNSW_WALK` points under `ENUMERATE_SMALL` pin
  `enumerate_max_rows <= corpus_rows`; unfiltered points leave
  `enumerate_max_rows` unset, and `BITPLANE_STAGED` points forbid
  `enumerate_max_rows` and patience. `patience_saturation_ppm` and
  `patience_hops` are set together, within range. No two points share an
  exact measurement cell, and distinct selectivity bands for the same
  `(k, output_precision, shape)` do not overlap.
- A point carries no shared-floor clamp (`floor_greediness_ppm` and
  `floor_clamp_min` are not fields of a point). A clamp makes the rows a walk
  returns depend on when another shard answered, which one measured recall
  cannot describe.

## How AUTO resolves

1. **Live identity, hardware & topology drift.** The policy's corpus and
   hardware identity (`provider_backend`, `scoring_fingerprint`,
   `corpus_generation`, `corpus_rows`, `deleted_docs`, `corpus_fingerprint`,
   `dimensions`, and `hardware_fingerprint`) is checked against the live fleet.
   `hardware_fingerprint` (`fleet_fingerprint`) hashes the sorted, deduplicated
   set of normalized per-shard `DenseHostProfile`s—independent of shard count
   across homogeneous hosts, while changing on any CPU/SIMD/core difference or
   unprofiled shard/relay. `corpus_fingerprint`, by contrast, hashes each shard
   by index together with its `num_vectors`, `deleted_docs`, `wal_generation`,
   `wal_high_watermark`, `stats_epoch`, and non-empty per-process
   `stats_incarnation` (peers reporting an empty `stats_incarnation` fail
   preflight). Adding, removing, replacing, or restarting any shard or relay—as
   well as any append, tombstone, replacement, snapshot swap, or hardware
   change—invalidates installed policies and fails `AUTO` closed to
   `EXHAUSTIVE`, disclosing the drifted field in
   `dense_execution.fallback_reason`, incrementing
   `turbovec_dense_policy_drift_total`, and writing a warning to stderr via
   `eprintln!` until `OptimizeDensePolicy` re-measures the live fleet (refusing
   only when the provider has no exhaustive technique).
2. **A route no point measures.** A `DECOMPOSED` composite never qualifies a
   point, because its dense walk opens under a floor the lexical leg seeds,
   which is not the walk a single-leaf stream measured. `AUTO` answers it
   exhaustively and names the cause in `fallback_reason`.
3. **Compact bitmap selectivity.** On filtered or `document_visibility`-scoped
   requests, the coordinator counts `|filter ∩ vectors|` directly over
   validated per-shard compact wire bitmaps (word-by-word popcount and
   disjoint-interval bitwise AND) without materializing document ID sets
   (`1,000,000` ppm when unfiltered and unrestricted).
4. **Exact-key qualification.** A point qualifies when its `k`, selectivity
   band, output precision, and execution shape (the transport the leaf runs
   over, see [below](#transport-of-a-single-dense-leaf)) match the request, any
   explicit `selection_k` equals `candidates`,
   `measured_recall_ppm >= target_recall_ppm`, **and** its approximate
   technique measured faster than the exhaustive one by the document's margin
   (`approximate_p50_us * 1000000 <= exhaustive_p50_us * max_speed_ratio_ppm`).
   Among qualifying points the fastest p50 wins, then fewest `candidates`,
   then `FAST` before `BALANCED`. Nothing is interpolated across keys,
   precisions, routings, shapes, or hardware. A single-leaf `AUTO` request
   that names a `selection_k` no point serves (none measured it, or the
   policy drifted) is answered exhaustively like any other unqualified
   request; the exhaustive answer has no candidate depth. Without a policy
   installed there is nothing for the depth to select, and naming it is
   refused as on any other mode.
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

The floor the shards share (`share_floors`, on by default) never steers a
walk: it only filters which rows a shard sends back. Pruning inside the walk
runs only when a request asks for it (`floor_prune`), and no point can; even
then it reads only the shard's own deterministic floor (`docs/hnsw.md`,
"Shared floor pruning"). Patience's ascent gate reads no floor at all: it
holds on every walk that has one (`docs/hnsw.md`, "Patience"), so a point
with patience stops each walk at the same hop on every run, however the
shared floor's arrival is timed. Before, the gate held only once a floor was
active, which in a fan-out meant only when the shared floor arrived early.

`floor_prune_mode = SEEDED_CAP` on `SearchRequest` adds a shallow seed pass
whose merged `k`-th best becomes every shard's deterministic floor, so a
shard whose rows cannot reach the answer stops early without reading a live
floor (`docs/hnsw.md`, "Shared floor pruning"). That answer is the same on
every run only while every shard answers; a shard lost during the seed pass
is reported as a WARN under `QUERY_STAGE_DENSE_SEED`. The seed's depth decides
how many of the best rows are found, and the same depth finds fewer the more
rows a shard holds (`docs/hnsw.md` has the numbers by shard size);
`seed_depth_percent` sets it. `BOUNDED_SHARED` adds a bounded walk past each
deterministic end and returns what it finds tagged `opportunistic`. No point
sets any of these; a request asks for them alongside `floor_prune = true`.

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
only: nodes refuse it on the streaming route.

## Transport of a single dense leaf

`--stream-search` is on by default. A single dense leaf on such a
coordinator streams, unless its plan needs a technique only the unary route
has; that request runs unary and returns what a unary coordinator returns:

| The plan | Runs | `DenseExecutionOutcome.unary_reason` |
|---|---|---|
| `BALANCED` (or a raw `staged_selection`) served by staged top-k | `UNARY` | `STAGED_SELECTION` |
| `AUTO` qualified by a `UNARY` point when no `STREAMING` point qualifies | `UNARY` | `UNARY_POLICY_POINT` |
| a raw `Search` that names `shard_beam_multiple` (a fixed reply per shard) | `UNARY` | `SHARD_BEAM` |
| an HNSW walk, unless only a `STREAMING` point qualified it, on a coordinator that streams no walks (`--stream-hnsw=false`) | `UNARY` | `HNSW_WALK` |
| any, on a coordinator started with `--stream-search=false` | `UNARY` | `STREAMING_DISABLED` |
| the dense leg of a `CASCADE` composite, or of an `RRF` or `SCORE_BLEND` that needs both legs in one call per shard | `UNARY` | `COMPOSITE_LEG` |
| anything else | `STREAMING` | `UNSPECIFIED` |

The dense leg of any other `RRF` or `SCORE_BLEND` composite is planned by this
table as a single leaf is. Both legs come in one call when the request asks
for rerank candidates, when a shard holds clustered vectors, or when the
caller's reads are restricted.

The planner asks the streaming route first. Only when it qualifies no point
(and the policy did not drift) does it ask the unary route, so a point
measured on either route keeps serving after the default changed, and a
drift is counted once. On a provider that can only approximate, the streaming
route may have no plan at all; a `UNARY` point still serves there.
When no point qualifies on either route, the exhaustive scan streams and
`fallback_reason` is the verdict on the route whose points come nearest to the
request: those measured for it, then those measured for another `k`, filter or
precision.
`DenseExecutionOutcome.shape` names the transport that ran.

A walk streams by default: its shards widen their unsettled walks together
under a bar the coordinator shares, which finds the hard queries' rows for a
few percent more work, and from `k = 100` on it answers faster than one reply
per shard (`docs/hnsw.md`, Widening together). `--stream-hnsw=false` asks each
shard for one answer instead.
`optimize()` measures the transport the fleet's searches run over. `QueryStream`
always streams, because its progress comes from the stream.

`tests/stream_search_default.rs` holds the streamed and unary
answers to each other and to an exhaustive monolithic reference on shards
past the 32,768-row bit-plane threshold.

## optimize()

`SearchService.OptimizeDensePolicy` (Admin; `examples/dense_optimize.rs` is
the CLI) measures a homogeneous shard fleet under a single-flight guard and
produces the policy:

- **Sample.** Supply representative held-out sample query vectors at the
  fleet's dimension, at least 64 of them: a sweep with fewer is refused
  (`INVALID_ARGUMENT`), because each cell qualifies on worst-query recall and
  serves on a p50 that over a handful of queries is noise.
- **Shape.** The points carry the shape the coordinator serves the measured
  techniques in: `STREAMING` for graph walks under `--stream-search` and
  `--stream-hnsw`, `UNARY` for every other walk and for staged selection,
  which no stream has.
- **Warm-up & Sweep.** For each precision pass (`QUANTIZED` native and, when
  fleet discovery reported the `fp32_sidecar` capability, reranked `FP32`),
  the coordinator runs an untimed exhaustive warm-up `Query` before timing
  `k` bands (default 10, 100, 1,000 and 10,000 within
  `max_k.min(corpus_rows)`; a `k` the request names above that limit is
  refused, not dropped). Every error fails the sweep and names the pass, the
  step (warm-up, truth run, or a cell's mode, technique and depth) and its
  `k`. A pass never ends with points for some `k` and none for the rest, and
  a sweep never ends with one pass's points alone. A `FAILED_PRECONDITION`
  is the fleet refusing what discovery found it serves, so the fleet is
  profiled again: if its identity, capabilities, host profiles or hedging
  changed, the sweep fails `ABORTED`, which a retry on a steady fleet can
  clear. Otherwise, or when that recheck cannot finish, the refusal keeps
  its code. The `fp32_sidecar` capability follows from exhaustive completion,
  not from a count of sidecar rows, so a shard missing exact-vector sidecars
  fails the `FP32` warm-up with its own "rebuild or backfill" refusal. Each
  truth cell verifies `ExhaustiveCertified` coverage without fallback; each
  candidate technique is measured at depths `k`, `2k`, `4k` and `8k`,
  verifying zero fallback, checking the receipt's output precision and
  candidate depth against the cell, and recording the bound
  `filter_strategy` from the execution receipt. Native approximate cells
  invoke in-process `SearchService::query` at `k = depth`, matching the
  per-shard candidate fetch (`fetch_k = depth`) that served `AUTO`
  dispatches for `policy_depth = depth` while scoring top-`k` recall in
  `O(k)` via pre-indexed ground-truth ID sets.
- **Unfiltered Selectivity Scope.** `OptimizeDensePolicy` measures unfiltered
  queries and records `filter_selectivity_ppm_min = filter_selectivity_ppm_max
  = 1_000_000`. On coordinators configured with restrictive
  `document_visibility` (or caller filters) where live visible selectivity is
  below `1,000,000` ppm, `AUTO` finds no matching selectivity band and fails
  safe to `EXHAUSTIVE`.
- **No hedged replicas.** A coordinator with a replica configured and a
  non-zero `hedge_delay_ms` refuses to measure (`FAILED_PRECONDITION`): the
  fleet profile covers primaries only, and which copy answers a hedged shard
  is a timer's call. Set `hedge_delay_ms` to 0 for the sweep. The knob is
  live, so every measured query and the sweep's end ask again, and a delay
  switched on mid-sweep ends it with `ABORTED`.
- **Whole answers only.** Every measured query refuses a partial answer
  (`allow_partial_results = false`), so a shard that fails or times out fails
  the sweep. A measured query a replica answered after its primary failed
  comes back `QUERY_STATUS_WARN` and ends the sweep with `ABORTED`.
- **Latency is one pass, with a margin.** Each cell is timed once,
  sequentially, over at least 64 sample queries on a live fleet. `AUTO`
  serves a point only when its `approximate_p50_us` is at most 90% of its
  `exhaustive_p50_us`, so a point that won by noise does not serve. Two
  sweeps of one fleet can still disagree on a point whose two p50s sit near
  that line. Timing never changes a point's measured recall, but it picks
  which qualifying point answers: the technique and the depth, each at its
  own measured recall at or above the target.
- **Bound & Recheck.** `max_runtime_ms` bounds fleet discovery, warm-up, every
  in-flight `Query` RPC, cell scoring, and post-sweep verification. A sweep
  that reaches `max_runtime_ms` before finishing every cell never installs a
  policy (even when `install = true`) and fails with `DEADLINE_EXCEEDED` naming
  how many cells finished. After a complete sweep, `LiveIdentity`, the
  provider capabilities the sweep chose its passes and techniques from, and
  normalized shard `DenseHostProfile`s are re-verified within the deadline
  and abort with `ABORTED` if concurrent mutations, capability changes or
  hardware changes occurred mid-sweep.
- **Install.** With `install`, `PolicySlot::install` serializes persistence
  under an async mutex, writes and fsyncs the policy on the blocking pool
  without holding the serving `RwLock` write guard, and swaps the serving `Arc`
  atomically. The save and the swap run in a task of their own, so a caller
  that disconnects mid-install cannot leave the file ahead of the serving
  policy. `install` replaces the file at the coordinator's
  `--dense-execution-policy` path, which exists because startup required it.
- **First policy.** Run the coordinator without `--dense-execution-policy`,
  run `dense_optimize --out=<path>` without `--install`, then restart the
  coordinator with `--dense-execution-policy=<path>`. A coordinator restart
  does not change the shards' identity, so the policy still matches.
