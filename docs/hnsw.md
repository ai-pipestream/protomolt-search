# HNSW graph provider (`hnsw`)

An approximate dense engine beside the default exhaustive embedded TurboVec
provider: a Hierarchical Navigable Small World graph (Malkov & Yashunin,
[arXiv:1603.09320](https://arxiv.org/abs/1603.09320)) over FP32 rows, scored
by inner product. It is written from scratch for this product; nothing is
linked, vendored or ported from another implementation. The attribution is
in `NOTICE`.

**This is a milestone, not a replacement.** The provider is complete as a
backend: it builds, serves from a memory map, streams, honors masks and
floors, lives through the segment lifecycle and reports exact scores. It is
not the gate of #54, and this document makes no product-level performance
claim for it: the harness in `benchmarks/ann/` measures it beside the
reference libraries on a fixture, and whether it serves a product query
path is decided by the measured dense execution policy of #58, not here.
Sharing its rows with the `.exact` sidecar is #71.

Code: `src/hnsw/` (`config.rs`, `distance.rs`, `graph.rs`, `image.rs`,
`merge.rs`, `reorder.rs`, `rows.rs`). Tests: the module's unit tests, `tests/hnsw.rs` (real nodes
behind a coordinator: planner refusals, corruption, streaming control,
masks and floors, the candidate depth, multi-node fan-out, filter regimes
through the Query API, Boolean dense leaves, the policy's enumerate
threshold) and
`tests/hnsw_lifecycle.rs` (ingest, seal, reopen, deletes, replacement,
snapshot, compaction). Harness engine: `hnsw` in `benchmarks/ann/`.

## Selecting it

The provider is chosen per shard or collection by name, exactly like the
default:

```toml
vector_backend = "hnsw"
```

`VectorIndex::create("hnsw", dim, bit_width)` takes the default parameters;
the rows are FP32 so `bit_width` plays no part (the descriptor reports 32).
Other parameters travel as the backend config through the existing gRPC
`ConfigureVectorBackend` RPC: `backend_kind = "hnsw"`, `config_format =
application/vnd.ai-pipestream.hnsw-config+protobuf;version=1`, and the
payload is the serialized `HnswConfig` message of
`proto/ai/protomolt/search/v1/search.proto`:

| Field | Default | Meaning |
|---|---|---|
| `m` | 16 | Neighbors per node in the upper layers; layer 0 keeps `2M`. 4 to 256. |
| `ef_construction` | 200 | Insertion beam: candidates considered per layer before the neighbor heuristic selects. At least `m`, at most 65,536. |
| `build_mode` | `PARALLEL` | `FIXED_ORDER` inserts rows in row order on one thread and reproduces the graph bit for bit; `PARALLEL` inserts from every thread under per-node locks. `UNSPECIFIED` is refused. |
| `seed` | fixed | Seeds the level draw of every node. |
| `locality_order` | `NONE` | Optional graph-locality vertex permutation (`#98`): `NONE` keeps ingest/replay slot order unchanged; `RCM` runs `O(V + E)` symmetrized Reverse Cuthill–McKee; `RECURSIVE_BISECTION` runs bounded min-cut recursive graph bisection down to 4 KB page-sized leaves (`max(8, min(64, 4096 / (4 · dim)))`) and is the recommended locality mode. |

`HnswConfig::backend_config()` builds it. Every field is part of the scoring
fingerprint (with the dimension, the backend version and the config format),
so two graphs built at different settings never share a fingerprint. The
fingerprint hashes the canonical re-encoding of the decoded message, so field
order or unknown fields on the wire do not change it.

A shard with a write-ahead log locks its provider configuration in the
log's manifest up to its first record, so configure the backend before the
first row (as the TurboVec shards do with their calibration); a compaction
replays from that manifest and refuses one without a usable configuration.

## What it may serve

The descriptor advertises `CONFIGURED_ANN` with `mask_enumeration`,
`patience_stop`, and `floor_pruning` (without `exhaustive_completion` on graph
walks):

- `UNSPECIFIED` and the retired mode values `1..=3` refuse on every dense
  request.
- `EXHAUSTIVE` pins every shard to the `Enumerate` regime across all live,
  filter-admitted rows (filtered or unfiltered), scoring original FP32 rows
  without walking the graph, and reports `resolved_mode = EXHAUSTIVE` with
  `coverage = EXHAUSTIVE_CERTIFIED` (`Fp32Scan` over every active part).
- `BALANCED` walks the graph under `hnsw-balanced-v1` (beam
  `max(k, selection_k) + 0.4 · sqrt(rows)`, at least 16, `ENUMERATE_SMALL`
  filter routing by default) and
  reports `resolved_mode = BALANCED` with `coverage = CANDIDATE_SET`.
- `FAST` walks the graph under `hnsw-fast-v1` (patience `0.99` over `15` hops,
  `SPEED` filter routing by default) and reports `resolved_mode = FAST` with
  `coverage = CANDIDATE_SET`.
- `AUTO` requires qualifying measured policy evidence before approximating; on
  this build (no policy type installed) `AUTO` resolves to `EXHAUSTIVE` and
  pins whole-set enumeration on every shard (`docs/query-api.md`).
- Recursive Boolean evaluation needs every member's score, which a walk
  cannot give. The shard runs a Boolean dense pass (`EXHAUSTIVE` or `AUTO`)
  pinned to the `Enumerate` regime ("Filters"): every member is scored at exact
  FP32. `BALANCED` and `FAST` inside a Boolean stay refused, as on every
  provider.

`QUERY_STATUS_SUCCESS` on a stream means every walk finished, never that
every row was evaluated.

## The beam

The query beam (`ef`) is deliberately not configuration: it is the request's
candidate depth, the number of candidates the planner asked the shard to
consider.

- `search(queries, k, options)` walks at the larger of `k` and
  `options.candidate_depth`, plus a **spare** of `0.4 · sqrt(rows)`
  candidates, where `rows` is what this graph holds: 126 on 100,000 rows, 400
  on 1,000,000. The beam is never below 16, the smallest breadth in the
  harness's sweep. A shard of several segments keeps the spare in each graph
  it walks.
- The spare is there because a beam only as wide as a small `k` settles on the
  first good rows it meets, and the larger the graph, the more of the best
  ones it misses. Rows found of the exact best `k`, on one shard of court
  vectors (256 dims, 200 queries):

  | rows, graph | `k` | beam `k` | with the spare | time per walk |
  |---|---|---|---|---|
  | 1,000,000, `M` 16, build beam 200 | 10 | 65.0% | 98.6% | 0.13 to 1.43 ms |
  | | 100 | 81.0% | 96.3% | 0.41 to 1.69 ms |
  | | 1,000 | 92.2% | 94.7% | 3.3 to 4.6 ms |
  | 1,000,000, `M` 32, build beam 400 | 10 | 72.8% | 99.8% | 0.40 to 2.08 ms |
  | | 100 | 88.6% | 98.8% | 0.71 to 2.68 ms |
  | | 1,000 | 97.2% | 98.3% | 4.5 to 5.9 ms |

  At `k = 10` the first beam is 16. The factor was chosen on 100,000 and
  1,000,000 rows with other queries; at 300,000 rows (`M` 16) it finds about
  97% at `k = 10` and 95% at `k = 100`.
- A named depth (`selection_k`, a policy point's `candidates`) is a number of
  rows to hand on, not a beam, and gets the spare too. Only
  `search_with_stats`, the harness's entry, takes a beam, and walks at exactly
  that.
- **A walk that has not settled widens.** A query unlike the indexed rows has
  its best rows far from each other, and a beam that is wide enough for other
  queries finds few of them. The walk can tell: it is still finding many of its
  best rows when it stops. So at its end, when more than 8% of its best rows
  (as many as the depth, at least 100) were found in the second half of its
  expansions, it doubles the beam and goes on from where it is, at most four
  times. It ends with the rows a walk with the wider beam from the start would
  have found, and scores none twice. A walk that patience or the floor ended
  does not widen, nor does a filter-aware one; a plain walk under a filter
  does. In a streamed search of several shards the shards decide this together
  ([Widening together](#widening-together)).
- The widest beam any shard walked with is reported:
  `ShardScanStats.widest_beam`, `StreamSearchSummary.widest_beam`,
  `SearchResponse.widest_beam` and `DenseExecutionOutcome.widest_beam`
  (withheld on document-scoped responses). It is 0 when no graph was walked.
  `beam_doublings` beside it is how often that walk doubled its beam: the most
  over the shards, 0 when none widened.
- Links are one-way, so a group of rows can link only to each other. A plain
  walk that runs out of links, or goes a while without finding new ones,
  before it has reached the graph's entry sets out again from the entry,
  once, keeping the rows it found and skipping those it has scored.
  `entry_restarts`, beside `beam_doublings` in the same messages, is how often
  that happened, summed over the queries, parts and shards.
- Streaming (`search_streaming_controlled`) has no `k`, so the depth must
  arrive in `VectorSearchOptions::candidate_depth`. The coordinator sends
  the request's depth in `StartStreamSearch.candidate_depth`, the node
  copies it into the options, the segmented wrapper copies it into each
  part's options, and a relay forwards it. Without a depth the provider
  refuses the stream by name rather than guessing.
- The depth a dense request executed at is reported:
  `DenseExecutionOutcome.candidate_depth` is set whenever an approximate walk
  runs (`BALANCED` or `FAST`, using the request's `k` or `selection_k`).
  `tests/hnsw.rs` drives two
  depths through a real node's streaming path and checks that they change
  the walk and that the reported depth is the executed one.

Exhaustive providers ignore the depth.

## Scores

Every score the provider reports is the product's exact score.

- **Kernels steer, the scalar scorer reports.** The SIMD kernels of
  `src/hnsw/distance.rs` score rows during the walk and decide which rows
  enter the beam. Every row that enters the reported result, and every row
  a stream emits, is rescored with `crate::exact_vectors::dot`, the scalar
  row-order accumulation, before it leaves the provider. Reported scores are
  therefore bit for bit the exact FP32 inner products of the stored rows on
  every kernel and every host, and comparable across shards that share a
  configuration. `reported_scores_are_bit_identical_to_the_scalar_scorer_and_ties_order_by_row`
  pins this for the unary and the streamed path.
- **Tie order.** Results order by score descending, then row ascending, on
  the unary path and within every streamed batch. Across batches a stream
  is best effort in discovery order (the walk emits as it proceeds).
- **Determinism.** Which rows a walk discovers depends on the graph. A
  `FIXED_ORDER` build is reproducible bit for bit per kernel (same machine,
  same binary): the kernels differ from one another in the last bits of a
  traversal score, so a different kernel may walk a different path. A
  `PARALLEL` build depends on thread scheduling and differs from run to
  run. Neither changes a reported score, only which rows are found.
- **Kernel bound.** Each kernel computes a floating-point sum of the exact
  products `qᵢxᵢ` in some association order, so against the scalar scorer a
  traversal score differs by at most `2·γ(d)·Σ|qᵢxᵢ|`, with
  `γ(d) = d·u / (1 − d·u)` and `u = 2⁻²⁴` (Higham, *Accuracy and Stability
  of Numerical Algorithms*, §3.1: each of the two sums is within
  `γ(d)·Σ|qᵢxᵢ|` of the exact value). The bound is checked against the
  scalar scorer on every available kernel at dimensions 1, 2, 3, 4, 7, 8,
  15, 16, 17, 31, 32, 33, 63, 64, 65, 127 and 1023 with negative scores,
  cancellation and near ties
  (`kernels_stay_within_the_bound_of_the_scalar_scorer_on_adversarial_rows`).

## The graph

Layered HNSW at uniform degree: `M` neighbors per node in the upper layers,
`2M` at layer 0. A node's level is a geometric draw with multiplier
`1/ln(M)` from a splitmix64 hash of `(seed, node id)`, so levels depend on
neither insertion order nor thread scheduling; both build modes share them.

Insertion follows the paper's Algorithm 1: a greedy descent from the entry
point to the node's level, then at each layer down to 0 a beam of
`ef_construction` (Algorithm 2), the neighbor heuristic (Algorithm 4, without
`extendCandidates` or `keepPrunedConnections`) to pick the node's neighbors,
reciprocal links, and the same heuristic to shrink a neighbor's list that
grew past its cap. A node whose level exceeds the current top becomes the
entry point once it is linked.

**Heuristic on directions.** The product's metric is the inner product and
rows are not required to share a length. The paper's test, "keep candidate
`c` if it is closer to the inserted node than to every neighbor already
kept", is applied to directions: `cos(c, base) > cos(c, s)`. Candidates are
still ranked by inner product with the base (the order the metric gives);
only the diversity test is angular. With unit rows this is the paper's test
on inner products; with rows of different lengths a long row cannot crowd
its neighbors out of a list by being long. The image keeps one `1/|row|`
per node (4 bytes) for it. The walk itself uses the inner product throughout.

**Flat memory.** Each kind of data is one contiguous array: FP32 rows; the
inverse norms; one level byte per node; layer 0 for every node at a fixed
stride of `2M + 1` cells (the count, then the neighbors); and for the nodes
that have upper layers, a compact index (`upper_slot[node]`, `NO_NODE` for
level-0 nodes) into one array of `M + 1`-cell blocks, a node's layers
`1..=level` consecutive. There is no `Vec<Vec<u32>>`. The visited set is one
bit per row; a walk uses one candidate heap and one result heap, both over
8-byte `(score, node)` entries ordered totally (score, then node), so heaps
behave the same on every run (see [Walk state](#walk-state)).

**One traversal distance per visited node, scored in bulk.** Every row the
walk visits is scored once from its FP32 row with the provider's own kernels
(`src/hnsw/distance.rs`): 8-row and 4-row batches on AVX-512F, 4-row batches
on AVX2+FMA (x86-64, chosen at run time with `is_x86_feature_detected!` while
the crate compiles for the x86-64-v2 baseline), 4-row `dot_batch4` and a tight
row-sequential `score_nodes` loop on NEON (aarch64, keeping contiguous cache
lines per row intact so 4-core builds and walks do not thrash shared LPDDR4X
row buffers), and a four-accumulator 4-row scalar batch elsewhere, with
single-row tails. Every batch kernel preserves its single-row kernel's exact
accumulation order per row, so a `FIXED_ORDER` build and walk visit the exact
same nodes bit for bit as single-row `dot`. Neighbor expansions and `enumerate`
pipeline software prefetching one batch ahead on x86-64 (`_mm_prefetch`, capped
at 8 cache lines on AVX-512F and 4 on AVX2/scalar so fill requests stay within
per-core MSHR budgets), while heuristic `select` prefetches upcoming pool
candidates and scores already-selected cache-resident neighbors in 4-row batches
without redundant prefetches.

**Parallel build.** `build_mode = PARALLEL` builds batches of at least 256 rows:
when starting from an empty graph (`entry = NO_NODE`), one thread first inserts
a sequential prefix of `max(ef_construction, 4·M)` rows to establish a connected
entry neighborhood and upper-layer skeleton, then the rayon pool inserts the
remaining rows in chunks of at least 64 rows. Link cells are `AtomicU32`, written
under striped per-node locks (16,384 stripes; one node lock held at a time,
so striping cannot deadlock); reads during a build take the node's lock too.
A node publishes its own lists by merging them with the back-links other
insertions wrote to it meanwhile (shrinking with the heuristic when the
merge exceeds the cap), so no concurrent link is lost; the test
`a_full_beam_visits_every_reachable_row` walks a parallel graph at a beam
of the row count and requires every row to be reached. A node that raises
the top level holds the entry lock through its insertion so no other
insertion starts from an entry whose upper lists are not yet written.
`FIXED_ORDER` runs the same insertion on one thread in row order.

### Walk state

What one walk keeps besides the graph is per thread and reused from walk to
walk (`src/hnsw/graph/scratch.rs`).

**Visited set** (`graph/visited.rs`). One bit per row in `u64` words, and a
list of the words the walk dirtied, each listed once. Marking a row reads its
word, writes the word's index into the next list slot, and keeps that slot
only when the word was zero, so there is no branch on what the walk has
already reached (with one, the bitset lost up to 11 percent to the stamps on
one core). A reset zeroes the listed words, or fills the whole set once the
walk dirtied one word in sixteen. At 100,000 rows that is 12.5 KB of bits
and 6.25 KB of list per thread against 400 KB of 4-byte stamps. The
set only grows: a thread that walked a larger graph keeps the larger set. A
row beyond the covered words is an index panic, as a row beyond the stamps
was; the rows that share the last word with the graph's last row (up to 63)
read as unvisited instead.

**Result and candidate heaps** (`graph/ranked.rs`). Both heaps hold one
`u64` per entry: the score's place in `f32::total_cmp` order in the high
half and the complement of the node in the low half. It orders exactly as
`Scored` does (score, then the smaller node), NaNs of either sign and any
payload, both zeros and infinities included, and maps back to the entry bit
for bit, so a sift compares integers and the walk is the walk it was. The
result heap is bounded at the beam: an entry that cannot beat its worst is
turned away on one comparison, and one that does takes the worst's place
with a single sift instead of a push and a pop. The patience window and the
graft walk of a merge use the same bounded heap. The candidate heap is not
bounded: a candidate that ties the beam's worst score, a disallowed row
routing a plain filtered walk, and any candidate under a beam full of NaN
scores are all still expanded, so dropping the worst candidate at `ef` would
change walks.

**Pinned.** `src/hnsw/tests/walk_identity.rs` and `search_identity.rs` hold
digests of the fixed-order graph and of 18 walk regimes over it (every row
scored and every hop in order, the outcome, the work counters, the results,
the visited set left behind), of unary answers at k = 10, 100 and 1,000
under masks and tombstones, of streams, and of the graphs that merging,
healing and repair leave. They were taken with the stamp array and
`BinaryHeap<Scored>` and did not change. The topical fixture runs the scalar
kernel and the tying one uses small integers that every kernel sums exactly,
so the digests do not depend on the kernel a host picks.

**Measured** on krick-1 (Ryzen 9 9950X, AVX-512F), challenge fixture, `M =
16`, `ef_construction = 200`, medians of three interleaved rounds, queries
per second before and after (`benchmarks/ann/results/walk-state-krick1-4b2d748`).
Recall is identical at every beam because the walks are identical; on one
core the hops and scored rows are too.

| filter | k | ef | recall | one core | | all 32 threads | |
| --- | --- | --- | --- | --- | --- | --- | --- |
| none | 10 | 16 | 0.718 | 121,644 → 127,628 | 1.05x | 2,008,830 → 2,118,757 | 1.06x |
| none | 10 | 64 | 0.966 | 33,708 → 37,731 | 1.12x | 596,026 → 670,512 | 1.13x |
| none | 10 | 128 | 0.990 | 17,345 → 19,404 | 1.12x | 322,279 → 367,221 | 1.14x |
| none | 10 | 256 | 1.000 | 9,324 → 10,595 | 1.14x | 183,344 → 207,441 | 1.13x |
| none | 10 | 1000 | 1.000 | 3,453 → 3,946 | 1.14x | 65,048 → 80,630 | 1.24x |
| none | 100 | 128 | 0.979 | 17,015 → 19,463 | 1.14x | 325,141 → 371,887 | 1.14x |
| none | 100 | 256 | 1.000 | 9,260 → 10,604 | 1.15x | 181,061 → 215,601 | 1.19x |
| none | 1,000 | 1000 | 1.000 | 3,404 → 3,980 | 1.17x | 66,358 → 79,942 | 1.20x |
| uncorrelated-50 | 10 | 16 | 0.846 | 25,385 → 25,550 | 1.01x | 453,506 → 461,340 | 1.02x |
| uncorrelated-50 | 10 | 64 | 0.989 | 11,618 → 12,117 | 1.04x | 218,593 → 232,469 | 1.06x |
| uncorrelated-50 | 100 | 128 | 0.999 | 7,442 → 7,860 | 1.06x | 142,987 → 157,845 | 1.10x |
| uncorrelated-50 | 100 | 256 | 1.000 | 4,917 → 5,347 | 1.09x | 95,086 → 108,123 | 1.14x |

Over all 25 cells the geometric mean is 1.07x on one core and 1.09x on all
threads; the cells that enumerate instead of walking (`uncorrelated-10` from
`ef = 128`) stay within 2 percent either way. At 1,000,000 rows
(`synthetic:1000000:64`), where the stamps were 4 MB per thread, the same
sweep is 1.06x to 1.12x on one core and 1.39x to 1.65x on all threads, and
the graph builds in 180 s instead of 194 s on one thread and 32 s instead of
39 s on 32.

Where the time goes, unfiltered at k = 10 and `ef = 96` on one core (self
time, 1 kHz sampler), in microseconds per query before and after: the two
heaps 13.2 → 6.7 (27.0% → 15.7% of the query), the visited set and the
neighbor filter 10.2 → 9.0 (20.8% → 21.2%), the layer search body 3.2 → 5.7
(the key conversions and offer logic the compiler used to inline into heap
code), link reads 2.2 → 1.6, the distance kernel 16.2 → 15.3, the whole
query 49.0 → 42.3.

**Measured and not kept.** Epoch tags per 64-row word instead of the word
list: 0.95x of the stamps on one core where the word list is 0.99x, and
1.01x against 1.06x on all threads (1.42x against 1.49x at 1,000,000 rows).
Sorted arrays instead of heaps (results best first, candidates in a second
array with the ones a full beam had passed parked behind it): slower than
`BinaryHeap<Scored>` at every beam, 0.98x at `ef = 16` and 64, 0.95x at 128,
0.92x at 256 and 0.84x at 1000, the shifts costing most while a wide beam
fills. The bounded heap over `Scored` entries rather than integer keys:
about 1.04x unfiltered at k = 10, where the keys give 1.05x to 1.14x.

## Appends and seal-time build

`add` appends raw FP32 rows and their inverse norms only (`Store::append_unlinked`);
no graph links are built per row during ingestion (#97). There is no online
per-row insertion path:

- **Seal / prepare (`MIN_GRAPH_ROWS = 256`).** `HnswIndex::write` and
  `HnswIndex::prepare` build the graph in bulk across all appended rows when the
  segment holds at least `MIN_GRAPH_ROWS` (`256`) rows (`PARALLEL` across rayon
  workers at `>= 256` rows, or `FIXED_ORDER` sequentially in row order). Below
  `MIN_GRAPH_ROWS`, sequential SIMD enumeration is faster than descending and
  walking HNSW layers on both x86-64 and aarch64 while returning exact 1.0
  recall, so tiny segments leave `entry = NO_NODE` and write zero link bytes.
  In fixed-order mode a graph is identical whether its rows arrived in one batch
  or many, which the determinism test pins.
- **Unlinked tail and tiny segments.** Before `prepare()` / `write()` (and on
  any sealed segment below `MIN_GRAPH_ROWS`), queries answer by SIMD batch
  enumeration (`View::enumerate_skipping` for unary top-`k`, chunked SIMD
  `stream_rows` for streaming) with online floor and top-`k` error-bound pruning
  so exact scalar rescoring runs only on rows the traversal kernel cannot rule
  out. On a segmented shard (`SegmentedProvider`), linked HNSW segments run
  before tiny unlinked segments, any seal-in-flight `frozen` image, and the live
  `tail`, carrying the running `k`-th score floor into the unlinked enumeration
  pass. Every row scored across unlinked parts is reported in
  `tail_enumerated_rows` (`ShardScanStats`, `StreamSearchSummary`,
  `SearchResponse`, and `DenseExecutionOutcome`; redacted on document-scoped
  responses).

## Filters

A filtered search carries an allow mask, one flag per row, as a byte per
row or as a bitmap (`vector::Mask`). The provider tests, counts and lists
the mask a word at a time when it is a bitmap; the byte form costs a pass
over every row to count. The mask's cardinality and the query's own
neighborhood decide how the query is answered, and the answer says which
regime ran (`hnsw::Answer`).

- **Enumerate.** Every allowed row is scored in row order and the result is
  the exact top `k` of the mask. The traversal kernel scores them all; the
  scalar scorer then settles every row the kernel cannot rule out (a row
  whose kernel score plus its error bound is below the k-th largest score
  minus its bound cannot be in the top `k`). Chosen outright when the mask
  allows at most the request's `enumerate_max_rows`, which a dense execution
  policy point carries from its measurement ("Through the product"). Without
  one it is chosen outright up to `ENUMERATE_ROWS_PER_PLAIN_ROW · ef · 2M`
  rows, fewer rows than even a plain walk scores (about `1.2 · ef · 2M` on
  the challenge fixture), and up to `ENUMERATE_ROWS_PER_WALK_ROW · ef · 2M`
  rows when the far probe finds the rows around the query too thinly
  allowed for the plain walk: fewer rows than a bridging walk would score,
  read in order instead of behind a cache miss each.
- **Filter-aware walk.** The layer-0 beam scores allowed rows only, and
  only they enter the candidate and result heaps. A disallowed neighbor is
  a bridge: it is not scored, its own allowed neighbors are scored in its
  place, until the expansion has scored one neighbor list (`2M` rows). This
  is the predicate-subgraph idea of ACORN-1 (Patel et al.,
  arXiv:2403.04871) on an unmodified graph. Chosen for a larger mask whose
  rows around the query are less than `PLAIN_LOCAL_SHARE` (20%) allowed.
- **Plain walk.** The unfiltered walk with the mask gating results:
  disallowed rows are scored and routed through. Chosen when the far probe
  finds at least 20% of the rows around the query allowed: there a
  disallowed row is cheaper to score and route through than to bridge
  around, and a bridging walk reads a whole neighbor list per bridge (914
  bridges a query on uncorrelated 50% at k 100). A mask gathered around the
  query is mostly allowed there whatever its global share, so near masks
  walk plain too.

Any regime can be pinned (`VectorSearchOptions::filter_regime`) so a
measurement can compare.

A mask can sit where the graph cannot serve it, or cost more to walk through
than to scan in mask order: one court, one tenant, a region away from the
query, or a correlated mask whose landing neighborhood clears the initial
sample while its best matches sit across disallowed bridges. Three checks
hand such a query to enumerate, so the answer is exact and bounded in work:

- **The far probe**, before the walk. The sample is the landing row's
  layer-0 neighbors and theirs, read from the links alone. When the mask's
  share of the rows predicts at least 8 allowed rows in the sample and
  fewer than a quarter of them are there, the query is enumerated. The same
  sample routes the rest: at least 20% allowed walks plain, and below that
  a mask of at most the enumerate threshold is enumerated.
- **The visit budget**, during a filter-aware walk (`#94`). Each expansion of the
  filter-aware walk counts layer-0 work units `layer0_scored + bridges`
  (one unit per layer-0 scored row plus one unit per disallowed bridge
  neighbor list read and probed). Across AVX2/AVX-512F and NEON (`d = 64` and
  `d = 256`), one random walk or bridge unit costs ~3.0–3.6× one sequential
  mask-ordered row in `enumerate` (`WALK_WORK_ENUMERATE_ROWS = 3.5` under the
  default `ENUMERATE_ROWS_PER_WALK_ROW = 4`, or scaled proportionally by an
  explicit `enumerate_max_rows / (4 · ef · 2M)` override with a floor of `1.0`).
  Once `work_units >= ceil(allowed / cost_ratio)` and the beam has not yet
  converged, the walk stops and hands the remaining unvisited allowed rows
  (`!scratch.seen(row)`) to `enumerate` (or `stream_rows`), merging with the
  allowed rows already scored so no row is scored or emitted twice.
- **A stranded walk**, after it. A walk that runs dry with its beam
  unfilled while the mask allows more rows reached an island; the query is
  finished by enumerating the unvisited allowed rows on both the unary and
  streaming paths, scoring and emitting no row twice.

A plain walk needs neither the budget nor the stranded check: its beam
fills from the rows it routes through.

None of the three applies to a pinned regime, which runs as pinned. All
three apply under a request's threshold: they only ever move a query to the
exact answer, and when `enumerate_max_rows` is supplied on the scan the visit
budget scales from that threshold.

Enumerating a far mask costs its allowed rows, as a filtered flat scan
does. That is the price of the exact answer where the graph has none; the
regime in the answer lets a caller see it was paid.

Seeding the walk instead was tried and is not in the provider. With the
probe tripped, 64 allowed rows drawn from across the mask were scored and
used as the walk's entries. On the challenge fixture's far masks (whole
k-means cells away from the query) recall at k 10 was 0.16 to 0.59 for
beams of 16 to 256 at a 50% mask and 0.30 to 0.50 for beams of 16 to 64 at
10%: the allowed cells are islands joined only through rows the walk may
not score, and a seed that lands in the right island but scores under the
beam's worst is never expanded. Entries kept per facet value, or links
kept per value, are what #55 names next for these masks; until one of them
holds recall, a far mask is enumerated.

What the regimes cost on the harness's challenge fixture (100,000 rows of
64 dimensions, k 10, one core of a shared 4-vCPU cloud host, queries per
second at the first beam reaching recall 0.95; `--hnsw-regime` pins a
regime). The host is noisy and the numbers are not a claim; they are why
the rules above are what they are:

| filter (allowed share) | filter-aware | plain | enumerate | provider's choice |
|---|---|---|---|---|
| uncorrelated 50% | 6333 | 4920 | 833 | 6735 |
| uncorrelated 10% | 7817 | 4512 | 2724 | 6843 |
| uncorrelated 1% | 9523 | 777 | 50707 | 45172 (enumerate) |
| near the query 10% | 7749 | 6255 | 2747 | 7215 |
| near the query 1% | 8859 | 5672 | 16621 | 14775 (enumerate) |
| far from the query 50% | recall 0.50 | recall 0.94 | 827 | 678 (probe, enumerate) |
| far from the query 10% | recall 0.17 | 130 | 2704 | 2208 (probe, enumerate) |
| far from the query 1% | recall 0.03 | 81 | 14549 | 13940 (enumerate) |

That table predates the bulk kernel (`#96`) and the plain routing. The
routing comes from a later sweep on the same fixture and host class
(M 16, ef_construction 200, queries per second at the first beam reaching
the recall, `--hnsw-regime` pinned; the uncorrelated 20% and 30% masks are
`bucket < 20` and `bucket < 30`, built for the sweep):

| filter | k | recall | filter-aware | plain | plain / filter-aware |
|---|---|---|---|---|---|
| uncorrelated 10% | 10 | 0.95 | 10774 | 7655 | 0.71 |
| uncorrelated 10% | 100 | 0.95 | 2162 | 2008 | 0.93 |
| uncorrelated 20% | 10 | 0.95 | 9071 | 11082 | 1.22 |
| uncorrelated 20% | 100 | 0.95 | 1978 | 2787 | 1.41 |
| uncorrelated 30% | 10 | 0.99 | 4813 | 6256 | 1.30 |
| uncorrelated 30% | 100 | 0.95 | 1919 | 3482 | 1.81 |
| uncorrelated 50% | 10 | 0.99 | 6288 | 6772 | 1.08 |
| uncorrelated 50% | 100 | 0.95 | 1833 | 3945 | 2.15 |
| near the query 10% | 10 | 0.99 | 3386 (enumerated) | 9432 | 2.79 |
| near the query 10% | 100 | 0.95 | 6978 | 7320 | 1.05 |

At ef 96 the old rule enumerated near-10's 10,252 allowed rows (under
`4 · 96 · 32 = 12,288`) where the plain walk was 2.8 times faster; that is
why only `ef · 2M` rows enumerate before the probe looks.

### Speed or exact

A provider that chooses the regime does so for one of two goals,
`VectorSearchOptions::filter_routing` (`vector::FilterRouting`):

- **`Speed`, the default.** The routing above: a mask enumerates outright
  only up to `ef · 2M` rows, where that is cheaper than any walk, and the
  probe walks the rest, plain or filter-aware. A mask between `ef · 2M`
  rows and the enumerate threshold that the probe walks gets an
  approximate answer at the request's beam.
- **`Exact`.** Every mask of at most the enumerate threshold
  (`ENUMERATE_ROWS_PER_WALK_ROW · ef · 2M`, or the request's
  `enumerate_max_rows`) is enumerated, so it gets the exact top `k` of the
  mask, as before the probe routing. Larger masks are routed as under
  `Speed`; their answer is approximate under either.

What the trade costs, measured on krick-1 (challenge fixture) when the
default moved from the exact rule to speed: near-10 at k 10, M 48, ef 32
went from recall 1.0 to about 0.94, and the mean recall over its sweep fell
by 0.014 (uncorrelated 50%: 0.012). At matched recall speed is faster
everywhere it moved: near-10 at k 10 and recall 0.99 went from 7,922 to
18,772 queries per second on one core, and near-10 at k 100 from 6,777 to
14,773 at 0.95.

Who selects which:

| caller | routing | how |
|---|---|---|
| the provider API | either | `VectorSearchOptions::with_filter_routing` |
| `BALANCED` through the product | `ENUMERATE_SMALL` (`Exact`) by default | `hnsw-balanced-v1`; `DenseQuery.filter_strategy = SPEED` selects `Speed` |
| `FAST` through the product | `SPEED` (`Speed`) by default | `hnsw-fast-v1`; `DenseQuery.filter_strategy = ENUMERATE_SMALL` selects `Exact` |
| `EXHAUSTIVE` or `AUTO` through the product | pinned `Enumerate` | scores every admitted row (`filter_strategy` must remain `DEFAULT`) |
| the harness | either | `--hnsw-routing=speed` (default) or `--hnsw-routing=exact` |

`--hnsw-regime=enumerate` (or `VectorSearchOptions::filter_regime`) pins
every filtered search to enumerate whatever the mask's size, which is
neither mode: it is the exact answer at the cost of scoring the whole mask.

`minimum_score` and a floor raised during a stream filter what is returned or
emitted, and nothing else: they may be live floors that rise with other
shards' timing, so no walk reads them. When floor pruning is enabled
(`floor_prune = true` on the scan, see "Shared floor pruning" below), the
layer-0 walk also prunes against `prune_floor`, the deterministic floor: the
caller's own, raised by the local `k`-th of the shard's earlier sealed
segments, once the ascent gate is satisfied.

## Patience

A layer-0 walk at a wide beam (`ef`) often finishes discovering new beam
members well before the candidate heap's best drops below the beam's `ef`-th
member, especially under ACORN-1 bridge expansions (`ef >= k = 100` on
50% predicates) or when `EF_FLOOR = 16` forces more expansions than `k = 10`
needs. When a search carries a `PatienceSpec` (`patience_saturation_ppm` in
`1..=1,000,000` and `patience_hops >= 1`), `search_layer` and
`search_layer_aware` track hop-to-hop beam saturation in `O(1)` time and zero
per-hop heap allocations (#95):

- **Beam-window survival (`PatienceWindow::Beam`).** Tracking survival over the
  full `ef` result beam avoids the small-`k` quantization cliff (`k = 10` can
  only express 90% or 100% survival, turning `s = 0.95` and `s = 0.99` into
  identical 10/10 zero-insertion checks). At the start of each layer-0
  expansion once `scratch.res.len() >= ef`, an element of the beam fails to
  survive iff it is evicted from `scratch.res` during that expansion and was
  not itself inserted during the same expansion (`patience_added` tracks at
  most `2M` insertions in pre-allocated scratch). When
  `ef - lost >= ceil(saturation_ppm · ef / 1,000,000)` holds for
  `patience_hops` consecutive expansions, the walk ends early (`Walk::Patience`)
  and increments `patience_stopped`.
- **Ascent gate.** Patience never counts until at least `max(ef, ascent_gate)`
  allowed rows have been scored locally at layer 0, so a cold entry point
  ascending toward the query neighborhood cannot be cut short before reaching
  the target basin (#72). The gate is the larger of the caller's
  `ascent_gate` and `gateK` of the request's `floor_k` and share, and it
  holds whether or not the search has a floor. It used to hold only once a
  finite floor was active; in a fan-out that floor was the shared one, so a
  walk waited for the gate only when that floor arrived early, and the same
  query stopped at different hops from run to run. Holding it always takes
  the slower, higher-recall side of that race every time.
- **Determinism when off.** With `patience == 0` (the default on `BALANCED`
  walks), zero extra heap operations run and a
  `FIXED_ORDER` walk visits the exact same nodes bit for bit.
- **Measured Pareto wins (`protomolt-ann-bench patience`).** Across zero-jitter
  `pi500p` (`Neon`, 16 GB NVMe Pi 5) and `krick-1` (`Avx512f`), beam-window
  patience (`s = 0.99, p ∈ {7, 15, 30}`) wins QPS at matched recall on 10/20
  cells on `Neon` and 7/20 cells on `Avx512f`, led by `uncorrelated-50 k = 100`
  (`2.14×` 1c / `2.08×` 4c on `Neon`; `3.18×` 1c / `3.14×` 4c on `Avx512f`,
  `2.30×` faster even at `recall >= 0.99` because plain HNSW cannot set
  `ef < k = 100`), `uncorrelated-10 k = 10` (`1.16×`–`1.18×`), and `court200k`
  `none` / `near-10` / `uncorrelated-50` `k = 10` (`+7.7%`–`+22.9%` over
  interpolated plain-`ef` QPS). `FAST` enables patience under `hnsw-fast-v1`
  (`patience_saturation_ppm = 990_000`, `patience_hops = 15`), while `BALANCED`
  leaves patience off so cells where plain `ef` already sits on the Pareto
  frontier pay zero cost.

### Through the product

- **The mask.** A shard resolves the request's filters into a bitmap from
  its column indexes ([Vector filters](vector-filters.md), "The mask from
  the columns") and hands the provider that bitmap on both scan routes.
  Segmented vectors give each sealed image its own span of it, so the
  regime is chosen per segment from that segment's allowed rows.
- **One search per shard on walks.** The unary scan (`SearchShard`) cuts an
  exhaustive scan index into chunks and masks each. A graph walk has no chunks
  to cut, and a mask naming one chunk's rows would make every chunk a filtered
  search of the whole graph, so a `BALANCED` or `FAST` graph walk runs once per
  query at the request's depth (`chunked::searched_topk`); `EXHAUSTIVE` and
  `AUTO` pin `Enumerate` across all admitted rows instead. The floor known at
  the start filters the result and the k-th best found is offered once, at the
  end.
- **The regime is reported.** Every filtered search is counted under the
  regime that answered it, per segment, and the counts travel with the
  scan's statistics through relays to
  `QueryResponse.dense_execution.filter_regimes` (`enumerate`,
  `filter_aware`, `plain`, and `budget_handoffs`). A query the probe, the
  visit budget, or a stranded walk handed over counts as `enumerate`, and
  one handed over by the visit budget also increments `budget_handoffs` so a
  measurement separates mid-walk budget handoffs from pre-walk and stranded
  ones. Absent when no search was filtered; withheld, like the rest of the
  physical layout, from a document-scoped response
  ([Query execution disclosure](query-disclosure.md)).
- **The enumerate threshold.** Under `ENUMERATE_SMALL` (`Exact`) routing, every
  mask of at most `ENUMERATE_ROWS_PER_WALK_ROW · ef · 2M` (or an explicit
  `enumerate_max_rows` override on the shard scan, as the harness measures via
  `--hnsw-enumerate-max-rows=N`) is enumerated, while larger masks are routed by
  the probe. Under `SPEED` routing, only masks up to `ef · 2M` enumerate before
  the probe looks ([Query API](query-api.md), "Dense execution contract").
- **Boolean dense leaves** run pinned to enumerate, as "What it may serve"
  says.

The plain share is the provider's constant: it is a property of the graph's
walks, measured above. Any `enumerate_max_rows` override on a scan is served as
supplied: every mask at or below it enumerates, and the probe routes only the
larger ones.

## Streaming

One walk per query at the request's depth. Every allowed row the walk
scores at layer 0 (the entry point included; the rows the descent scores
are not) and whose exact score is at or above the floor is emitted, in
batches of up to 64 as the walk proceeds, each batch ordered score
descending then row ascending. To seed the coordinator's global top-`k`
floor without waiting for 64 layer-0 candidates, `StreamHook` performs an
early first-flush after `STREAM_FIRST_FLUSH_HOPS = 2` layer-0 expansions
whenever at least `STREAM_FIRST_FLUSH_ROWS = 8` rows are buffered above the
current floor.

The control callback is polled after every expansion:

- `Stop` (`StopStreamSearch` / `TVS1` UDP `CANCEL = 2`) abandons the walk
  immediately (`status = QUERY_STATUS_WARN`, `end_reason = ABANDONED`). A
  caller that cancels discards what the shard had sent; a coordinator that
  left the shard out at its safety timeout keeps the rows it had already
  received (`docs/query-status.md`).
- A floor raised by either callback gates what the rest of that query and
  every later one emit, and a buffered row that fell below a floor raised
  since it was scored is dropped before the sink sees it. It never changes
  which rows the walk reaches: the walk and its patience read only the prune
  floor, which is fixed for the stream, so the same query over the same
  shard scores the same rows whatever floors arrive and whenever they do.
- A single-query pruning stream also keeps the best `floor_k` exact scores it
  scored at or above the prune floor, whether or not the live floor let them
  out, and reports the `floor_k`-th as `local_kth`. A segmented shard raises
  its later segments' prune floor with it. While it is kept, an enumerate
  pass prefilters against the prune floor rather than the live one, so that
  the local `k`-th never depends on floor timing either.
- A coordinator that keeps the best `k` rows says so in
  `StartStreamSearch.keep_rows`. A graph stream then leaves out a row that
  scores under `keep_rows` others it has scored itself, since these rank ahead
  of it in any answer; a row that ties is sent, because the coordinator orders
  ties. A segmented shard counts for each segment on its own. The walk is the
  same, and so is `local_kth`. Opportunistic rows are held to the floors
  alone. A search for parents names no `keep_rows`: a row under the best `k`
  may be the only one of its parent.

- A stream scores a row again with the scalar scorer only when the kernel's
  score leaves it a chance to be sent or to count for the local floor. The
  bound on the kernel's error is one for the whole index, taken from its
  longest row, because reading each row's own norm costs a cache miss.
  Batches grow from 64 rows to 1,024 as a stream goes on.

### Widening together

A shard that decides alone whether to widen also widens for rows that are
only good on that shard. When the shards hold different topics, most of that
work can never reach the answer. So the shards of a streamed search first all
finish their normal beam, and then only those widen that found a row late
that could still matter:

1. The coordinator offers it: `StartStreamSearch.widen_together`.
2. A shard with an unsettled walk sets the walk aside and says `Unsettled`,
   with its answer up to there. It holds no lock and no thread while it waits.
3. Once every shard has settled, failed or paused, the coordinator sends the
   paused ones a bar, `StreamWidenBar`: the score at place `2k` among all the
   rows found, but at place 100 when `2k` is deeper than that, and at place
   `k` when `k` is. When
   there are fewer rows than that, it sends none and every paused walk goes
   on.
4. A walk goes on when a row it found in the second half of its expansions
   scores at least the bar. From there it is the walk of a shard alone: the
   same rows, none scored twice. The shard sends what is new and scores at
   least the bar, and its summary: at least `k` rows of the shards score at
   or above the bar, so a row under it cannot be in the answer.

For a small `k` the coordinator does not have the scores it needs, because
the live floor keeps rows from being sent. Each shard then reports its best
`k` scores itself (`best_scores`), so that the bar never depends on when a
floor arrived. The answer is the same whatever order the shards finish in.
A relay passes its children's `Unsettled` up as one and the bar down.

A walk goes on over the graph, the live rows and the identities it began
with. What a write or a compaction does meanwhile changes nothing for it, as
it changes nothing for the rows already sent: a shard's whole answer is of
the moment the scan read it.

A paused walk ends without going on in these cases. The shard's first answer
then stands, certified as it was:

- the wait ended: `max_wait_ms` (the request's shard timeout) passed, or the
  coordinator closed its side;
- the shard failed or timed out after it paused.

Such an answer can hold fewer of the best rows than the same search has when
every shard goes on, and it says so. `SearchResponse.widenings_skipped`
counts the shards, and the answer has status WARN with one
`QUERY_ISSUE_REASON_WIDENING_SKIPPED` issue for each shard the coordinator
asked that skipped, or that is a relay with such a shard below it. The first
walk of the shard is whole and in the answer, so the issue names no lost
shard: coverage stays complete, a search that refuses a partial answer is
served, and a cursor goes on (`docs/query-status.md`).

None of this holds under a first depth (`SEEDED_CAP` on the streamed route,
below), where a paused walk is a first beam about `gateK(k, p)` deep rather
than a walk to the depth asked: it can miss a share of the shard's rows in the
answer, 2% to 5% of them in the reviews' measurements at `k = 3,000`. Such a
first beam never stands for a shard's answer. A shard that fails after its
pause, or cannot be told the bar, makes the search run again without the cap;
a paused shard not heard from again before the shard timeout has timed out,
so a search that refuses a partial answer fails with `DEADLINE_EXCEEDED` as
it does when a shard stops in its walk; and a node whose own wait for the bar
ends goes on alone, unpruned, to the depth asked.

The pages of a list are searches of their own, each deeper than the one
before it, so a later page's walk can find a row that ranks before its
cursor and that the earlier page missed. The page counts such rows and
warns with `QUERY_ISSUE_REASON_ROWS_BEFORE_CURSOR`, and the list goes on
(`docs/query-api.md`, "Rows found before the cursor").

A waiting walk keeps the images it goes on over when a flush or a compaction
replaces them. A node keeps those of two sets of a shard's segments at most,
however many walks wait: once walks have paused on two newer sets, an older
one waits no longer. It goes on at once with every walk it paused, as a shard
that decides alone does, and sends its rows before any bar. The coordinator
offers that with `StreamWidenOffer.rows_before_bar`, and a relay passes the
offer on. For a caller that does not take rows before its bar, the wait ends
there and the first answer stands as above.

When the caller goes away or sends `Stop`, the walk is dropped. A walk that
goes on never waits for its reader: what the reader has not taken waits in
the process's stream backlog, as for every streamed scan.
A node process keeps at most 64 MiB of paused walks, over all the shards it
serves. A walk is counted from its pause until it has ended, also while it
goes on. One that does not fit widens at once, on what its shard knows alone,
as does the walk of an unsealed tail, which writes may change.
`StreamSearchSummary.widening` counts each of these, and
`SearchResponse.widenings_at_once` counts the shards that widened at once or
went on alone. Such a shard skipped nothing, so the answer carries no issue
for it. Its rows depend on the node's load all the same: it went on with every
walk, also with those the other shards' rows would have ended, so it can find
rows the same search does not find on an idle node. In 76 answers that
differed for this reason on random fleets, each held more of the true best
rows than the idle answer, and none fewer.

`SearchRequest.widen_alone` has each shard decide alone in a streamed search
too. That finds slightly more: on 8 shards of 250,000 court rows split by topic
99.42% against 99.15% at `k = 10`, for 77,000 scored rows against 54,000, and
the same at `k = 1,000`. The hard queries show it most: in a rerun at
`k = 10` the worst tenth found 0.935 of the true rows when shards widened
together against 0.960 when each decided alone, and the worst single query
0.30 against 0.60.

Each shard still decides alone in a unary search, a hybrid one, a search of a
single shard, and a streamed one that collapses parents, asks for rerank
candidates, prunes with the shared floor, walks share-first, asks for
opportunistic rows or scans exact vectors. A streamed and a unary search can
therefore differ in a few rows.

Deciding alone costs a unary search time. Its unsettled walks all widen at
once, on every shard, while in a streamed search most paused walks find no
row at the bar and end there. On 8 shards of 1,000,000 court rows placed
evenly, 200 queries, one machine under other load, against the same walk
without widening at the same first beam:

| `k` | rows scored, unary | rows, streamed together | rows, no widening | mean time, unary | no widening |
|---|---|---|---|---|---|
| 100 | 133,131 | 115,983 | 111,059 | 4.5 to 4.7 ms | 3.8 to 4.0 ms |
| 1,000 | 303,913 | 267,545 | 251,504 | 9.5 to 9.9 ms | 8.2 ms |
| 10,000 | 1,087,951 | 1,064,294 | 1,054,999 | 38.4 to 41.3 ms | 37.5 to 38.2 ms |

The unary time follows its rows: about 20% more of both at `k = 100` and
`k = 1,000`, and little at `k = 10,000`, where few walks are unsettled. What
the widening buys is the hard queries: the worst tenth of queries finds 0.936
against 0.857 of the true rows at `k = 100`, 0.959 against 0.886 at `k =
1,000`, and the worst single query 0.86 against 0.20. Streaming, the default,
gets nearly the same for 4.4% more rows than no widening at `k = 100` and 6.4%
more at `k = 1,000`: at `k = 100` its worst tenth finds 0.9335 and its worst
single query 0.82.

### How a streamed scan ends

A shard's scan ends in one of two ways, and the certificate says which:

- **By its own rule** (`status = QUERY_STATUS_SUCCESS`): the walk converged
  (`WALK_CONVERGED`), an enumerate pass scored every allowed row
  (`EXHAUSTED`), or shared floor pruning cut the walk at the floor
  (`FLOOR_PRUNED`). A shard certifies only when every segment and its live
  tail ended this way.
- **Abandoned** (`status = QUERY_STATUS_WARN`, `end_reason = ABANDONED`): the
  shard read the coordinator's `Stop` before the walk ended, or the stream
  closed under it. Nothing orders a `Stop` against the end of the walk, so a
  shard that reads it only afterwards may still certify the walk, and the
  coordinator discards whatever a stream delivers after its `Stop`. The
  coordinator sends `Stop` only when the caller cancels, the query fails, or
  the shard's safety timeout passes.

The coordinator only raises floors. No request frame and no datagram ends a
walk early and leaves it complete: `StreamSearchRequest` field 5 and `TVS1`
opcode 3 are reserved and never read, and no clock on either side closes a
scan as a usable result. Relays merge their children's `StreamEndReason`
values (`Abandoned > FloorPruned > WalkConverged > Exhausted`).

### Shared floor pruning (`#72`)

When `floor_prune = true` on `StartShardSearch` / `StartStreamSearch` (paired
with `floor_k`, `floor_greediness_ppm`, and `floor_clamp_min`, advertised via
`VectorBackendCapabilities.floor_pruning`), HNSW cuts layer-0 walks short
against the prune floor (`Walk::Floor`, `end_reason = FLOOR_PRUNED`,
`status = QUERY_STATUS_SUCCESS`).

The prune floor depends only on the request and the shard's own data: the
caller's `prune_floor`, raised by the local `k`-th best of the segments the
shard has already searched. The floor the coordinator broadcasts never
prunes a walk; it only filters which rows a shard sends back. A walk that
pruned against the broadcast floor reached different rows depending on when
that floor arrived, so results changed from run to run with CPU speed and
network timing. Rows a walk reaches only because it is allowed to read the
live floor are opportunistic rows, tagged so that the deterministic answer can
always be recovered from a response (`BOUNDED_SHARED` below).

- **Kernel-vs-exact numerical slack.** HNSW traverses with SIMD `dot` kernels
  whose lane association differs from `exact_vectors::dot`. Before comparing any
  traversal score `c.score` against a caller or shared exact floor `f`, the walk
  subtracts Higham's deterministic pairwise-summation error bound
  `4 · γ(d) · ‖q‖₂ · ‖x‖₂` (`γ(d) = d · u / (1 − d · u)`, `u = 2⁻²⁴`, with
  `‖x‖₂ = 1 / inv_norm[u]` already stored in `PMHNSW01` and `‖q‖₂` computed once
  per query), guaranteeing zero false-negative stops from floating-point
  reassociation across `Scalar`, `Avx2`, `Avx512f`, and `Neon`.
- **Expected-share ascent gate (`gateK`) and clamp.** Because a shard's fixed
  entry point may sit far from the query, applying a floor at hop 0 would
  sever the ascent path before reaching the query basin. Given `floor_k = k` and
  this walk's eligible-row share `p = share_ppm / 1,000,000` (`s_e / E` across
  the planned shard set, scaled proportionally across local segments), the
  variance-padded ascent gate is
  `gateK = ceil(k · p + 16 · sqrt(k · p · (1 − p)))` and the clamped gate is
  `G = min(local_eligible, max(clamp_min, ceil((1 − g) · gateK)))` with default
  `DEFAULT_FLOOR_CLAMP_MIN = 8` and `g = floor_greediness_ppm / 1,000,000`
  (`0` = full `gateK`, `500,000` = half gate clamped by `clamp_min`, `1,000,000`
  with `clamp_min = 1` = hop-0 floor). Only after `allowed_scored >= G` at
  layer 0 does a candidate with `c.score + slack < floor` terminate the walk.
- **Segmented search.** Within a shard (`SegmentedVectors`), sealed HNSW
  segments run before unlinked `frozen`/`tail` slices (`#97`). Once the
  segments searched so far hold `k` rows at or above the prune floor, their
  local `k`-th raises the prune floor for the later segments, which prune
  their layer-0 walks once their segment-proportional `gateK` is met. A unary
  search computes it from every part's hits before any live floor filters
  them, and a stream from each walk's `local_kth`; the live floor filters
  once, at the shard's edge.
- **Seeded cap across shards (`floor_prune_mode = SEEDED_CAP`).** A request
  that turns pruning on without naming a mode runs `SEEDED_CAP`, or
  `LOCAL_ONLY` where a seeded cap cannot run; the answer names the mode and
  why (`floor_prune_mode_choice`, table below). Under `LOCAL_ONLY` a shard's
  walk prunes only on what the shard itself found,
  so a shard whose rows all score below the global `k`-th still walks to its
  own end. `SEEDED_CAP` first asks every shard for its best `gateK(k, p)` rows
  (`p` the largest share any shard holds) with floor pruning off and no floor
  relayed between shards, so each seed answer depends only on that shard's
  rows. Just under the `k`-th best of the merged seed rows is the cap; the
  main pass sends it to every shard as `prune_floor`, and the seed rows join
  the main pass's rows before the final merge, so the answer holds every row
  the cap was measured from. A seed with fewer than `k` rows proves no cap
  and the main pass runs as `LOCAL_ONLY`. The seed reports under
  `QUERY_STAGE_DENSE_SEED`, so a shard lost during it is named with that
  stage. A seed's rows are numbered as the shard copy that gave them numbers
  them, and some may go away before the main pass. Every shard answer
  therefore names the copy and the state of its rows in `rows_version`, read
  under the scan's own lock: the copy's lifetime, whose identity is random,
  and a count of the changes to its rows other than appends. The main pass,
  unary or streamed, asks the copy that answered the seed first, and sends it
  the seed's version as `rows_since`. A copy keeps up to 4 MiB of the rows
  that were deleted or replaced (262,144 rows deleted one at a time, or far
  more in large deletes), and answers which went since that version
  (`rows_retired`). Those leave the seed; the rest are rows the main pass read
  too, under the same ids. A relay's version holds its children's, so that it
  can ask each about its own; it accounts for its rows when the same children
  answer both passes and each does.

  A streamed search whose shards widen together measures the cap without a
  separate seed pass. Each shard's first beam is `gateK(k, p)` deep
  (`StreamWidenOffer.first_depth`): it widens as any walk does until it has
  settled at that depth, and pauses there. Once every shard has paused or
  finished, the coordinator tells them a bar just under the `k`-th best of the
  rows the first beams sent, and each goes on from its paused beam to the
  request's depth, pruning under that bar. So no walk runs twice. Under the
  bar the walk keeps a routing margin: it prunes only below the last of its
  best `found + max(64, 6 found)` scored rows, `found` counting those at or
  over the bar, since a walk cut at the bar itself ends right at the rows it
  has to return and misses some of them. A request's floor greediness `g`
  keeps `1 - g` of that margin, so a greedy request prunes at the bar. A
  graph whose full beam is less than twice its first one gains too little
  from the wait: it walks the whole depth at once, pruning nothing. The rows
  the bar came from are in the answer; when a failed copy leaves fewer than
  `k` of them at or over it, the run is dropped and runs again as
  `LOCAL_ONLY` (`seeded_cap_dropped`), and so is a run where a shard failed
  after its pause, since its rows stop at its first beam. Once half of the
  shards have paused, they wait as long again for the rest and no longer:
  then the bar is the cap of the rows in hand, lower than all first beams
  would give but proven the same way, and a shard that pauses later hears it
  at once. So a slow or silent shard does not hold the others at their first
  depth. A paused shard that is not heard from again before the shard
  timeout has timed out, as a shard still scanning has; a node whose own
  wait for the bar ends goes on alone to the depth asked. Below a relay, a
  paused child the relay stops waiting for counts as failed, so the search
  runs again without the cap. The first depth comes from the largest share
  of the rows among the coordinator's own children, so behind relays that
  each hold a large share it is close to the whole depth, and those shards
  walk it at once. A node or relay of a version that predates first depths
  refuses the offer: the coordinator serves that search
  with the seed pass, and the next 1,024 searches too, before it offers a
  first depth again. `CoordinatorServiceImpl::with_stream_seed_pass` asks for
  the seed pass always.

  When `k` rows of the main pass and the seed score at or over the cap, ties
  included, a row the cap filtered out scores under all `k` and cannot be in
  the answer, whatever rows the cap was first measured on. A stream also needs
  them at or over the highest floor its run shared. What a walk that ended at
  the cap did not reach is a matter of recall, as under any floor. With fewer
  than `k` such rows the main pass runs a second time under a cap measured on
  the seed rows that are left (`SearchResponse.seeded_cap_lowered`). The main
  pass runs without a cap, as `LOCAL_ONLY` with nothing of the seed
  (`seeded_cap_dropped`), when the second cap does not hold either, or when a
  shard cannot account for its rows: another copy answered after a failover
  or a hedge, its replica won a race and then broke, the shard restarted, was compacted, lost more rows than it
  remembers, or is gone. Every pass runs within the request's one deadline.
  Appended rows change nothing: the seed's rows still stand.

  The answer is the same on every run only while every shard answers both
  passes over the same rows: a cap measured without a lost shard's rows can
  differ, and the request then answers with a WARN status (or fails when
  partial results are not allowed) rather than claiming the same answer. The
  cap is a row floor: named, `SEEDED_CAP` needs `floor_prune = true` and
  refuses `collapse_parents` and an exact fp32 scan.

  | The `Search` request | Runs | `floor_prune_mode_choice` |
  |---|---|---|
  | no `floor_prune`, greediness or clamp, or `floor_prune = false` | no pruning | `UNSPECIFIED` |
  | `floor_prune = true`, or a greediness or clamp with `floor_prune` absent, no mode | `SEEDED_CAP` | `DEFAULT` |
  | the same with `collapse_parents` | `LOCAL_ONLY` | `LOCAL_FOR_COLLAPSE` |
  | the same on an exact fp32 scan | `LOCAL_ONLY` | `LOCAL_FOR_EXACT_SCAN` |
  | a named mode | that mode, with its refusals | `NAMED` |
  | a `HybridSearch` with `floor_prune = true` (no mode field) | `LOCAL_ONLY` on its dense leg | not reported |

  A seeded cap that is dropped reports `LOCAL_ONLY` with
  `seeded_cap_dropped` and keeps its choice.

  **The seed's depth decides the recall.** The cap lies above most of what
  the seed looked at, so the main pass adds few rows where the shards hold
  similar shares of the answer, and the seed finds what a graph walk of its
  width finds. `SearchRequest.seed_depth_percent` multiplies the depth, up to
  `k`, where the seed is as deep as `LOCAL_ONLY` and finds what it finds.

  The two tables below were measured before walks kept spare candidates
  ("The beam") and before a streamed walk sent only its own best rows, so
  today's searches find more at a small `k` and stream faster.

  Best rows found, and mean time, on eight shards in one process on four
  cores, three sets of queries, streamed unless it says unary
  (`LOCAL_ONLY` finds the same on both routes; full depth finds what it finds):

  | rows per shard, data | `k` | `LOCAL_ONLY`, unary | streamed | full depth | 2x | 1x |
  |---|---|---|---|---|---|---|
  | 1,000,000 evenly spread, 32 dims | 1,000 | 99.2%, 10 ms | 32 ms | 15 ms | 97.4%, 12 ms | 91.3%, 9 ms |
  | | 10,000 | 99.97%, 60 ms | 191 ms | 94 ms | 99.6%, 53 ms | 97.7%, 42 ms |
  | the same, one shard 8 times slower | 10,000 | 99.97%, 335 ms | 820 ms | 488 ms | 99.6%, 280 ms | 97.7%, 232 ms |
  | 1,000,000 clustered, 32 dims | 1,000 | 99.94%, 8 ms | 17 ms | 12 ms | 99.8%, 10 ms | 99.6%, 8 ms |
  | | 10,000 | 100%, 47 ms | 107 ms | 72 ms | 99.92%, 34 ms | 99.5%, 27 ms |
  | 100,000 evenly spread, 256 dims | 10,000 | 95.6%, 72 ms | 182 ms | 113 ms | 87.4%, 67 ms | 77.9%, 55 ms |
  | 100,000 clustered, 256 dims | 10,000 | 99.8%, 68 ms | 134 ms | 99 ms | 97.6%, 52 ms | 92.6%, 39 ms |

  So `SEEDED_CAP` saves time for a caller who can do with fewer of the best
  rows, most on clustered data. For the same rows the unary `LOCAL_ONLY` route
  is the faster one nearly always. The same depth finds fewer rows the more a
  shard holds and the larger `k` is: on shards of 25,000 rows 1x found 99.5% at
  `k = 1,000`. Every value and the cases left out here are in the measurement
  on `#251`.
- **A bounded look past the cap (`floor_prune_mode = BOUNDED_SHARED`).** A
  `SEEDED_CAP` search that then has every shard of its main pass walk on past
  its deterministic end, for at most `SearchRequest.max_opportunistic_hops`
  expansions per walk. The bound is required; there is no default.
  `SearchResponse.hits` is one list by score. The rows without a tag are the
  `SEEDED_CAP` answer and carry their place in it as `baseline_rank`, from 1.
  Rows the extra work found are added when they score at or over the last of
  those, each with `opportunistic = true` and rank 0, so the list can hold
  more than `k` rows. A caller who wants the best `k` takes the first `k` of
  the list; one who compares runs drops the tagged rows, because which of them
  arrive can depend on when the live floor reached a shard.

  Tagged rows travel apart from the others: `SearchShardDone.opportunistic_hits`,
  and stream batches marked `StreamSearchBatch.opportunistic`. They take no
  place in the coordinator's top `k`, raise no floor and prove no cap. A row
  the answer already holds, from the seed or another walk, is not listed
  again. The tagged rows of a shard that failed, or whose replica took over,
  leave with the copy that sent them. When a cap is lowered or dropped, only
  the last run's tagged rows count; after a dropped cap they are the ones past
  the end of `LOCAL_ONLY` walks. It is refused where `SEEDED_CAP` is, and with
  `include_rerank_candidate`, whose payload tagged rows do not carry.

  What the extra rows are worth: best rows found counting the tagged ones, and
  mean time, unary, on eight shards in one process on four cores, one set of
  queries (60, 40 and 20 by `k`), seed depth 1x:

  | rows per shard, data | `k` | `LOCAL_ONLY` | `SEEDED_CAP` | 512 hops | 4,096 hops |
  |---|---|---|---|---|---|
  | 1,000,000 evenly spread, 32 dims | 100 | 87.5%, 3 ms | 80.4%, 3 ms | 99.3%, 13 ms | 100%, 51 ms |
  | | 1,000 | 99.2%, 8 ms | 91.4%, 7 ms | 97.5%, 15 ms | 99.97%, 49 ms |
  | | 10,000 | 99.98%, 54 ms | 98.0%, 29 ms | 98.0%, 38 ms | 99.9%, 66 ms |
  | the same, one shard 8 times slower | 100 | 87.5%, 8 ms | 80.4%, 11 ms | 99.3%, 63 ms | 100%, 286 ms |
  | 1,000,000 clustered, 32 dims | 100 | 99.7%, 3 ms | 98.5%, 4 ms | 99.98%, 9 ms | 100%, 23 ms |
  | | 10,000 | 100%, 48 ms | 99.7%, 22 ms | 99.7%, 23 ms | 99.98%, 36 ms |
  | 100,000 evenly spread, 256 dims | 100 | 43.9%, 5 ms | 35.2%, 5 ms | 78.1%, 32 ms | 96.7%, 96 ms |
  | | 1,000 | 79.4%, 15 ms | 55.8%, 10 ms | 68.8%, 33 ms | 94.3%, 94 ms |
  | | 10,000 | 95.7%, 72 ms | 78.0%, 44 ms | 78.0%, 54 ms | 91.3%, 102 ms |

  The gain is at small `k`, where a walk is short and stops before it has seen
  the best rows. 64 hops found next to nothing in every case. At `k = 10,000`
  `LOCAL_ONLY` finds as many or more in less time, except on clustered data.
  The bound is spent by every walk of every shard, so a slow shard pays for
  all of it.
- **Opportunistic rows past the deterministic end
  (`VectorSearchOptions::opportunistic_hops`).** A pruning walk normally
  stops where its prune floor leaves nothing to expand. With a bound of
  `h >= 1` expansions it keeps the candidates the floor pruned, down to the
  lower of the prune floor and the live floor, and walks on from the best of
  them once the deterministic walk is over. Up to that point the walk is the
  deterministic walk hop for hop, its results stay the deterministic answer,
  and its outcome is the one the deterministic walk had. Every allowed row
  scored after it is opportunistic: reported apart from the deterministic
  rows (a separate per-query list in unary results, batches tagged
  `opportunistic` in a stream) at the same floor, and never counted in the
  stream's local `k`-th. So setting the opportunistic rows aside gives back
  exactly the deterministic answer, whatever the live floor did. Neither a full beam nor patience ends this
  phase, since the beam is the deterministic answer and every candidate in it
  is one the deterministic walk would not expand; `h`, a candidate below the
  candidate floor, or a stop does. A stream runs every deterministic walk
  first, of every query and every segment, each suspending its phase where
  it ends (the candidates it kept and the rows it reached); the phases
  resume once every deterministic row is out, so a stop during them leaves
  the stream completed and costs no deterministic row. The bound needs
  enabled floor pruning, `0` is refused, `search_with_stats`, which has no
  place for the extra rows, refuses it, and so does `embedded-turbovec`,
  whose full scan has no walk to go on past its end.
  On one 25,000-row shard of eight under the fleet's cap, a bound of 8 adds
  8 expansions per walk: at most 0.1 ms, for 0.4 opportunistic rows per
  query at `k = 10` (where the cap leaves the shard nothing to walk, so the
  phase is all extra work), 13.6 at `k = 1,000` and 0.1 at `k = 10,000`
  (`tests/hnsw/opportunistic_cost.rs`).
- **Provenance and telemetry.** When `floor_prune = true` (with optional
  `floor_greediness_ppm` and `floor_clamp_min` on the shard scan), shards ending
  via `Walk::Floor` report `end_reason = FLOOR_PRUNED`, summed across relays
  into `SearchResponse.shards_floor_pruned` and
  `DenseExecutionOutcome.shards_floor_pruned` (withheld on document-scoped
  responses).

The 16-shard Raspberry Pi 5 fleet measurements that stood here (`court200k`,
straggler shard 13 slowed by `350 µs/hop`) and the centroid topology hint
comparison (`#101`) were taken while walks pruned against the broadcast
floor, so they no longer describe this pruning, and the straggler speedups
were produced by an injected delay. Issue #252 re-measures on clean shards
without injected delays.

### Replicas build separate graphs (#609)

Each copy of a shard builds its HNSW graph by itself: `BuildMode::Parallel`
is the default, every node seals its segments, and every copy numbers its
rows independently. Copies share one graph only at a snapshot base
installed from the repository; segments sealed later are built per copy.
A replica that answers for a shard, after a hedge or a failover, therefore
walks a different graph from the primary's and can return slightly
different rows near the `k`-th score. That is accepted on two conditions.
The shard's rows come from one copy: the copy whose first message was
taken gets the shard's bar, the other copy is cancelled, and nothing it
sent reaches the collector, the shared floor or the cutoff. And the
replica's answer meets the same recall bar as the primary's.

## Rows and their identity

The graph traverses and scores FP32 rows behind the `RowSource` trait
(`src/hnsw/rows.rs`): the dimension, the row count, the row-major values
and a row accessor. In this milestone the provider owns them: `OwnedRows`
on the heap, `MappedRows` over the image's row section when the index is
served from a memory map. The trait exists so that #71 can bind the graph
to the product's `.exact` sidecar, which holds the same rows, and the trait
carries the identity that binding must match, `RowSourceIdentity`: the
dimension, the row count and the SHA-256 over every row's little-endian
`f32` bytes in row order. That digest is the one `ExactVectorStore` keeps
over its payload, so an image's rows and a sidecar's rows compare by one
number; `row_source_identity_is_stable_and_matches_the_exact_sidecar` pins
that the heap, loaded and mapped identities agree and equal the sidecar's.

A row's transcript (`row_transcripts`) is the bytes its score is computed
from: `HNSW`, the dimension, then the stored FP32 row little-endian. Nothing
else in the image reaches a reported score, so rewrite proofs compare rows
by content.

## Image and serving

The image (`PMHNSW01`, format 1) is a 192-byte little-endian header with a
CRC32, then the sections (rows, inverse norms, levels, upper slots, upper
bases, layer 0, upper layers, plus optional 64-byte-aligned `node_to_row` and
`row_to_node` `u32` bijection sections when a seal-time `locality_order` map is
present), each on a 64-byte boundary, then a SHA-256 trailer over everything
before it. Offset 68 packs `top | (locality_order << 8) | (has_node_map << 16)`,
leaving `LocalityOrder::None` images byte-for-byte identical to the base format.
An unlinked image (`n == 0` or `n < MIN_GRAPH_ROWS`, recorded with
`entry = NO_NODE`, `top = 0`, `upper_nodes = 0`, `upper_cells = 0`) stores only
the header, aligned `rows` and `inv_norm` sections, and the SHA-256 trailer,
omitting all five link sections (saving ~141 B/row at `M = 16`). Loading parses
and checks the header first (magic, format, CRC, every count, unlinked and
locality-flag invariants, and that the counts lay out to exactly the file's
length) before any section is allocated or touched, then verifies the trailer,
validates the inverse `node_to_row` / `row_to_node` bijection when present, and
(when linked) walks the structure: levels against the cap, the compact upper
index, every list's count against its cap, every neighbor id against the row
count, its own id and its level. After that no index into the graph can go out
of bounds.

`load_mapped` maps the file and serves the graph and the rows straight from
the map: the section alignment makes the typed views aligned, nothing is
copied to the heap, and `is_mapped()` is true. Scores are bit for bit those
of `load`. A mapped index is sealed: `add` and `write` refuse.

## Storage and memory

**Image bytes per row:** `4 × dim` for the row, 4 for the inverse norm, 1
for the level, 4 for the upper slot, `4 × (2M + 1)` for layer 0, plus `4 ×
(M + 1)` per upper layer the node has (about `4 × (M + 1) / (M − 1)` per row
on average) and 4 per upper node for its base. At `dim = 64`, `M = 16` the
challenge fixture's image (100,000 rows) measures 402 bytes per row, 256 of
them the FP32 row; at `M = 32`, 529.

**Whole shard.** A shard stores its FP32 rows twice in this milestone: in
the image and in the `.exact` sidecar every provider shares (`4 × dim` per
row behind an 80-byte header, so 256 bytes per row at `dim = 64`). The
dense storage of a shard is then about 658 bytes per row at `M = 16` and
785 at `M = 32` for `dim = 64`, before the BM25 store, the live-document
overlay and the WAL. #71 removes the duplicate by binding the graph to the
sidecar's rows.

**Peak build memory.** Measured as the peak resident set of the harness
process building the challenge fixture (100,000 × 64, `ef_construction =
200`) minus the same process with an engine that builds nothing
(`enumerate`, which only holds the fixture): 44.3 MB at `M = 16` against a
40.2 MB image, 57.2 MB at `M = 32` against 52.9 MB; a single-thread build
peaks at 43.3 MB at `M = 16`. The flat arrays grow once per batch to their
final size (every array is reserved for the batch before it is filled), so
the peak is the image plus the per-thread scratch (the visited set, two
heaps bounded by `ef_construction`, the lock stripes) and allocator slack:
8 to 10 percent over the image at this shape. These figures were taken with
a 4-byte visited stamp per row per thread; the bitset of
[Walk state](#walk-state) takes about 0.38 MB per thread off them here.
Writing the image streams the arrays and allocates nothing of that size;
loading it mapped allocates nothing.

## Lifecycle on a node

A node runs the provider through every path the exhaustive providers take;
`tests/hnsw_lifecycle.rs` drives each through real nodes.

- **Sealed segments.** Staging a segment and opening a catalog admit a
  provider whose contract is the exhaustive quantized scan or a configured
  ANN traversal (`segments::admitted_quality_contract`), with the artifact,
  row-alignment and fingerprint checks unchanged. A flush seals the tail
  into an hnsw image; a reopen serves the images through the map
  (`VectorLoad::Mapped`) or from the heap, and both give the sealed catalog's
  answers bit for bit. An unsealed tail is volatile until a flush seals it,
  as on every provider; a shard with a write-ahead log rebuilds it from the
  log on open.
- **Deletes.** Deleted rows reach the provider as the allow mask and are
  excluded from unary results and from streams, in sealed segments and in
  the tail alike.
- **Replacement.** `CommitReplacements` retires the old row from every dense
  answer and serves the revision, in the tail and after the seal that
  follows.
- **Snapshot.** An hnsw image installs with its `.exact` sidecar and BM25
  store, answers at the slot offset, and survives a restart.
- **Compaction (`#76`, `#99`).** Online compaction (`src/compaction.rs`,
  `src/reshard.rs`, `src/hnsw/merge.rs`) snapshots the shard's sealed mapped HNSW
  segments before replay, matches each surviving dense output row against its
  source `(segment_idx, old_local_slot)` (verifying FP32 bit equality so a
  replaced vector never inherits stale edges), and merges the output graph via
  `HnswIndex::merge_with_remap` (`MergeStrategy::JoinSet`) rather than rebuilding
  from scratch:
  1. **Donor transplant and tombstone link healing (`#76`).** Qualifying linked
     source segments (`>= 64` surviving rows and `>= 35%` survival ratio, matching
     `dim` and `M`) elect the segment with the most surviving rows as the donor.
     Surviving donor nodes retain their levels and 100% of their surviving 1-hop
     edges under the dense `0..N` numbering; any adjacency list that held a
     deleted neighbor refills its vacated slots from heuristic-diversified and
     top-scoring 2-hop bridges across deleted neighbors, wires reciprocal
     `connect_back` links, and promotes a surviving top-level entry (inheriting
     the deleted entry's surviving highways across layers when `entry` itself was
     tombstoned). On 10% and 30% tombstone sweeps (`protomolt-ann-bench merge`),
     `HnswIndex::heal_tombstones` runs **9.5×–10.3×** (`10%`) and **4.1×–4.2×**
     (`30%`) faster than a clean rebuild on `challenge` (`100k × 64d`) and
     **22.3×–32.4×** (`10%`) and **11.0×–18.5×** (`30%`) faster on `court200k`
     (`200k × 256d`), matching rebuild `recall@10` within `0.003` and matching or
     exceeding rebuild `recall@100` (`+0.000` to `+0.005`).
  2. **Greedy `K`-dominating join-set merge (`#99`).** Each non-donor qualifying
     segment selects a join set comprising all upper-layer nodes (`level >= 1`)
     plus a greedy `K`-dominating layer-0 cover (`JOIN_DOMINATION_K = 2`, ordered
     by surviving degree descending; ~21–24% of non-donor rows on `challenge`,
     ~40–43% on `court200k`). Only the join set and any unlinked tail/tiny-segment
     rows run full `LinkBuilder` insertion, interleaved round-robin across
     segments; the remaining ~57–79% of non-donor layer-0 nodes run a bounded
     local layer-0 beam walk (`GRAFT_MAX_EXPANSIONS = 40`, zero upper-layer
     descent) seeded from their surviving intra-segment neighborhood and the
     merged layer-0 CSR neighborhoods of their join-set neighbors, followed by
     direction-heuristic pruning, intra-cluster slot retention, and reciprocal
     `connect_back`. Across 2, 4, and 8 equal and skewed segments, `JoinSet`
     runs **2.0×–5.7×** faster than `FullRebuild` (**1.6×–2.1×** faster than
     `#76`'s `DonorReinsert`) on both `avx2+fma` and `neon` while holding recall
     within `0.005` of `FullRebuild` (and exceeding `FullRebuild` `recall@10` on
     every 2/4/8 layout on `court200k` `neon`). When no linked segment qualifies
     (for example a multi-bucket hash sub-sample below 35% survival or a 100%
     tombstoned donor), merge falls back cleanly to `FullRebuild`.
  3. **Directed forward-BFS connectivity repair (`#99`).** Every merged, healed,
     or rebuilt image runs an `O(V + E)` forward BFS from `entry` on layer 0,
     tracking spanning-tree parents (`bfs_parent`) so reciprocal connections never
     detach a mutual cycle, bridging leaf/duplicate islands in `O(m0)` via their
     direct visited neighbors and multi-node islands via a masked layer-0 walk
     from `entry`, and leaving `unreachable_from_entry() == 0`.
  4. **Fresh column indexes after remap (`#76`).** `ChildImage` writes the
     post-remap `Bm25Store` with lazy `OnceLock` `FacetRows` and `NumberRows`
     caches uninitialized (`OnceLock::new()`), so pre-compaction cached bitmaps or
     sorted `(value, row)` tables are dropped with the retired `OpenedSegmentSet`
     and built fresh on first filtered query against the compacted segment.
  5. **Locality row reordering (`#98`).** When `locality_order` is enabled
     (`RECURSIVE_BISECTION` or `RCM` in `src/hnsw/reorder.rs`), neighbor lists keep
     `select()`'s exact relative candidate order while nodes and stored rows are
     permuted to cluster layer-0 neighborhoods onto shared cache lines and 4 KB OS
     pages:
     - **At seal (`Flush`):** WAL, `Bm25Store`, `.exact`, `LiveDocs`, `parent_ids`,
       and column filter structures keep their ingest-assigned slot IDs untouched;
       `HnswIndex::write(&self)` constructs the permuted `PMHNSW01` image without
       mutating the shared frozen-tail `Arc`, persisting an `8 B/row`
       (`node_to_row` + `row_to_node`) bijection served zero-copy from the mmap
       (translating external filter masks into node-order `Bits` once per query and
       remapping reported/streamed hits back to external slot IDs).
     - **At non-partitioned compaction:** `compact_log_with_sources` folds the
       locality permutation directly into the child segment's global slot order,
       aligning WAL, `id_map`, `Bm25Store`, `.exact`, `parent_ids`, fresh lazy
       `FacetRows` / `NumberRows` caches, and `.hnsw` (`has_node_map = false`,
       `0 B/row` map overhead) under one shared locality-ordered ID space
       (partitioned compaction preserves `PartitionRange` contiguity and falls back
       automatically to the seal-local `NodeMap`).
     - **Measured `RECURSIVE_BISECTION` vs `RCM` trade-off (`protomolt-ann-bench reorder`):**
       `RECURSIVE_BISECTION` seeds each balanced split with an `O(V + E)` bucketed
       max-overlap hemisphere queue (preventing HNSW's small-world angular-diversity
       shortcuts from polluting initial cuts) followed by `O(V + E)` bucket-sorted
       Fiduccia–Mattheyses pair-swap refinement down to page-sized leaves. On
       `challenge` (`100k × 64d`), `RECURSIVE_BISECTION` adds `4.2%–10.7%` to build
       time, shrinks mean `|u - v|` **20.5×** (`33,680 → 1,624`) and unique 4 KB
       vector pages/query up to **10.3×** (`4,037 → 391`), boosts pure in-RAM
       mapped QPS **+10% to +14%** (`Avx512f`), **+14% to +24%** (`Avx2`), and
       **+16% to +40%** (`Neon`) at `0.0000` recall delta, and cuts cold ext4 NVMe
       `majflt`/query **6.0×–9.5×** (`1,586 → 167` at `ef = 160`, **8.2×** higher
       cold NVMe QPS). On `court200k` (`200k × 256d`, `223 MiB` `.hnsw`),
       `RECURSIVE_BISECTION` adds only `1.0%–7.4%` to build time, cuts median
       `|u - v|` **7.7×–8.8×** (`35,908 → 4,064`), boosts pure in-RAM mapped QPS
       **+15% to +30%** on `Avx512f` (`p99` cut **2.0×–2.6×**), **+9% to +22%** on
       `Avx2`, and **+7% to +10%** on `Neon`, cuts cold NVMe `majflt`/query
       **30%–36%** (**+45% to +56%** cold NVMe QPS), and reduces `64 MiB` cgroup
       (`mapped > page cache`) `majflt`/query **6%–12%** (`+13% to +72%` 4t QPS) —
       whereas FIFO breadth-first `RCM` smears across small-world shortcuts on
       multi-chunk corpora (`same_4k_row_page_frac` `2.63% → 0.29%`). Prefer
       `RECURSIVE_BISECTION` whenever locality ordering is enabled.
  A publication interrupted between the write of its outputs and the publish of
  its manifest rolls back at open: the staged segment and the marker are removed
  and the old generation serves.

## What this does not do yet

- No performance claim. The harness numbers in `benchmarks/ann/` describe a
  fixture on one host; the product decides what the provider serves through
  the measured dense execution policy of #58.
- The FP32 rows are the provider's own copy, as FAISS `HNSWFlat` keeps one.
  Sharing them with the `.exact` sidecar through `RowSource` is #71.
- Collapse (#73) and per-value seeded entries (#55) are later tickets.
- No measured dense execution policy ships for it; AUTO stays refused until
  one is measured on a real corpus.
