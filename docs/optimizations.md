# Engine optimizations

How pipestream-search keeps memory bounded and latency low, organized by
pipeline stage. The figures come from the CourtListener corpus: 9,740,254
opinions chunked into 86,633,399 passages (dim-256 vectors, 8 shards of
10,829,174 chunks each). They come from different setups, so each one
below says where it was measured:

- A figure with no other label is a run note from building and serving
  that corpus on the build machine (16 cores and 32 threads, 121 GiB usable). No record of it is
  in this repository.
- Figures marked with a round are from [TEST_RESULTS.md](../TEST_RESULTS.md):
  Round 1 on the build machine, Round 3 on two hosts, Round 5 on the
  five-machine fleet. That page's battery is from July 2026 and shares
  its limits: Round 1's probes were taken from the indexed corpus (each
  probe's own row is the FP32 top-1 and is almost always found by the
  4-bit cluster too, which raises recall and probably the pruning gains),
  query counts are small (20 recall probes and 40 latency queries per
  configuration in Round 1, 64 per cell in its concurrency grid, 200 per
  cell in Round 5's hedging grid), and the engine predates sealed
  segments, mmap and HNSW. Read that page's opening note before quoting
  any of them.

## Measured results

![Exhaustive (quantized) search latency vs shard count](benchmarks/scaling_ladder.svg)

![Recall vs exact fp32 search](benchmarks/recall_rerank.svg)

![Collaborative floor sharing pruning](benchmarks/floor_sharing_pruning.svg)

![Hedged replicas by failure mode](benchmarks/hedging_by_failure_mode.svg)

The numbers behind the charts are written inline in
`benchmarks/make_charts.py`, which regenerates them (it also draws a fifth
chart, throughput against concurrent clients, which is on the
TEST_RESULTS page). Their sources:

- Latency against shard count, recall, and floor-sharing pruning: Round 1
  on the build machine, from `sweep-8x-cb8192.jsonl` and
  `sweep-ladder.jsonl` (cluster_sweep, as Round 1 lists them) and the
  `layout_equivalence` and `fp32_recall` example outputs.
- Throughput against concurrent clients: Round 1's concurrency grid,
  recorded as `sweep-concurrency.jsonl`.
- Hedged replicas: Round 5 on the five-machine fleet; the page names no
  record file for it.

None of those records is in this repository, so the inline numbers cannot
be checked against them here.

## Indexing

**One analysis pass per opinion.** The chunker sends each opinion to the
analysis sidecar once and receives sentence spans, token spans, and
per-sentence embeddings together. Chunk boundaries are planned client-side
from the spans. Because the embedding model is linear (a static table
lookup with mean pooling), a chunk's vector is the token-weighted mean of
its sentences' vectors — computed exactly, with no second embedding call,
when sentences are packed into chunks. Measured throughput (run
note): ~3,500 opinions/s (~31,000 chunks/s) through one JVM sidecar at 24
concurrent streams. The README's court pipeline section gives about 860
opinions/s for the same chunking stage from another run; neither run's
settings were recorded, so the two cannot be reconciled here.

**Resumable, fail-fast chunking.** The chunker writes chunks and
embeddings through an ordered writer that only ever appends a contiguous
prefix of input lines. On any analysis failure it stops at the last
contiguous line instead of buffering past the gap, so a rerun resumes at
exactly the right line and the output can never silently skip a document.
A final reconciliation refuses to exit cleanly unless every fed opinion is
accounted for.

**Two files, one order, no join state.** Chunks (NDJSON) and embeddings
(fixed-stride binary records) are written in the same order. The ingest
driver therefore joins them by walking both files in lock step and
asserting key equality at each position — and because embedding records
have fixed stride, any shard's block is a direct seek. The driver holds
tens of MB regardless of corpus size; an earlier version that materialized
one shard's block held 27 GB.

**Spill-and-merge BM25 construction.** Building postings in a heap map
costs roughly 5x the raw data in allocator and pointer overhead: a
10.8M-chunk shard peaked at 105 GB RSS. The spill builder keeps a 256 MB
buffer of `(term, doc, tf, offsets)` entries; when full, the buffer is
sorted by `(term, doc)` and written as a run, and document texts stream to
a spill file at add time already in their final section encoding. Flush
k-way merges the runs in one sequential pass. Doc ids only grow, so runs
never overlap within a term and the merge is concatenation in run order.
Output is byte-identical to the in-memory builder (enforced by test).
Measured build memory: under 1 GB per shard.

**Memory-mapped serving.** A flushed shard reopens as an mmap over the
postings/doc-store file and the vector index; the OS page cache is the
buffer pool. The transition is in-process (builder dropped, reader
opened) — no restart. A resident 10.8M-document shard holds only per-doc
tables in heap; node RSS at startup is a few MB against a 48.6 GB
postings file and 1.4 GB vector index.

**Seeded, locked calibration.** TQ+ quantization parameters are fitted
once from a stride sample of the corpus (~289k vectors), broadcast to all
shards before ingest, and locked for the index lifetime. Every shard
quantizes identically, so scores are comparable across shards and across
experimental cluster builds.

**Write-ahead log, born partitioned.** Every ingested document and vector
batch is logged before acknowledgment, hashed into 64 buckets by id. A
shard's history can be replayed offline to split one shard into N, merge
several into one, or redistribute N shards into M — without re-embedding
and without a live cluster. Split children reconstruct the parent's top-k
bitwise (verified by `reshard_verify`).

**One writer per shard.** Nodes refuse a second concurrent ingest stream
(`ABORTED`: the shard has taken nothing of it) rather than interleave positional ids
from two writers. Parallel ingest is expressed by giving each driver a disjoint
shard range over the same node list; block offsets are computed globally,
so any partition of the ranges reproduces the same cluster. A writer whose connection
died gets past its own dead call: its next one says that the earlier is over
(`WriteCall` in the metadata), and the node ends that one first. Our own clients do so
by themselves. What had arrived of the earlier call is stored. A writer that sends the
stream again names the call that it repeats (`WriteCall.first_try`), and the shard goes on
behind the rows that it has. The log counts them, so a restart and a compaction keep the
count, and a crash that loses rows loses them in the count too. A shard that can't tell
refuses the stream and takes nothing of it: one without a log, one whose copy has taken
over, or one that lost the start of the call in a crash and knows no earlier call of the
writer. The coordinator sends a part of a routed write again by itself when its connection
is lost, once. A call that was given up can
arrive late. The shard refuses it if the writer has begun another one there since; if not,
it is stored.

## Coordination

**Share-nothing coordinators.** A query is owned end to end by one
coordinator; the only cross-request state is the immutable current topology
(the shard map). Calibration lives on shards, floors are per-query. Coordinators
scale horizontally behind a load balancer with no shared memory, and a
coordinator tree (coordinators implementing the node search interface)
composes for very wide clusters because top-k merge is associative.

**Collaborative floor sharing.** During a query, each node streams its
running k-th-best score to the coordinator; the coordinator aggregates the
maximum and pushes it back down; nodes prune the rest of their scan
against it. The pruning is lossless: a score below the global k-th best
cannot appear in the final top-k. Sharing is toggleable per node
(`share_floors`) so A/B comparisons run on identical data.

**Seeded floors (`initial_threshold`).** The fork's search-kernel patch
lets a caller seed the top-k floor before a scan begins, so a shard
starting late — or a coordinator with a prior from sibling shards —
prunes from the first block instead of only after its heap fills. Every
heap initialization site in the kernels honors the seed; a chunked-scan
test enforces this against upstream changes.

**Conflated floor relay.** Floors are monotone maxima, so only the
latest value matters. The coordinator folds every raise into one watch
cell per query; a per-stream forwarder relays whatever is newest when it
wakes, collapsing a burst of raises into one message per stream. Nodes
add a configurable delta gate (`floor_delta`): a raise smaller than the
delta stays local. Both trim exactly the overhead the two-host
experiments measured (Round 3), and neither can change results — a delayed or
skipped floor only defers pruning.

**Pooled channels, deadlines, hedged retries.** One lazily-established
HTTP/2 channel per node serves every concurrent query (per-query
connection setup was pure overhead on the fan-out path). The shard
safety timeout (`shard_timeout_ms`) turns a stalled shard into a named
`SHARD_TIMEOUT` issue or a failed query, and shards with a configured replica get a hedged second
search after `hedge_delay_ms` — first success wins. A replica that
has caught up answers the same; one that has not lacks the newest rows, and the answer
says so with `REPLICA_ANSWERED` (`docs/query-status.md`).
It can cost throughput: a latency-triggered hedge selects for the
bottleneck shard by construction, so on a healthy bandwidth-bound fleet
it duplicates work exactly where the query is already waiting (Round 5,
five-machine fleet: 25–40% throughput lost, no tail to recover). Against
a stalled process it does what it is for, cutting fleet p99 by 26–37% in
the same round, with the hedge legs winning most of their races. The rule the measurements give is to set
the delay above the healthy p99, and to keep it off otherwise.

**Global ids without coordination.** Shards are assigned disjoint slot
offsets (stride 25M); a global document id is `slot_offset + local id`.
No id allocator, no consensus, and any subset of shards can be queried
independently.

**Comparable BM25 scores.** The coordinator gathers corpus-wide document
frequencies and lengths (`TermStats` fan-out) and sends the global stats
with each shard query, so per-shard BM25 scores merge correctly instead
of reflecting shard-local statistics.

**Resharding as replay.** Because ingest is logged, routing experiments
are derivable rather than re-ingested: the same 8 block-routed shard logs
replay into a hash-uniform 8-shard cluster (`reshard --logs=... --split=8`)
for measuring block vs uniform routing under identical data.

## Searching

**Quantized SIMD scan.** Vector scoring uses upstream turbovec's 4-bit
TurboQuant kernels: lookup-table dot products over interleaved codes,
with AVX-512/NEON paths and block-level pruning against the current heap
minimum.

**Chunked scans with mid-scan floor injection.** Nodes scan in chunks of
SIMD blocks and re-read the shared floor between chunks, so coordinator
updates take effect mid-query. In Round 1, over the full corpus on 8
shards, floor sharing cut the vector candidates collected per query by
31 to 62% across k = 10 to 10,000, with a hit-signature gate confirming
identical results with sharing on and off. (An earlier version of this
paragraph quoted a roughly 6x cut on a 100k-opinion canary; no record of
that run exists in the repository, so it is removed.)

**BM25 over the map.** Term lookup binary-searches a fixed-stride
directory (18-byte entries plus a term blob); postings decode lazily from
the map. Occurrence offsets stored per posting slice highlights directly
out of the stored original text.

**Hybrid fusion.** Vector and BM25 legs run per shard and fuse with
reciprocal-rank fusion, either shard-local (one round trip) or
coordinator-level with a rescore pass for exact lexical scores on the
fused candidate set.

**Measured, gated experiments.** `cluster_sweep` sweeps k across a live
cluster twice — floor sharing on and off — asserting bitwise-identical
hits before reporting `candidates_collected`, so pruning claims are
backed by a correctness gate rather than assumed.
