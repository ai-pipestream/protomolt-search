# Immutable aligned segments

The segment catalog is the **only layout of a persisted shard**.
`NodeService` serves a `SegmentedShard` (`src/segmented.rs`): the catalog's
sealed segments plus one heap tail, read as one shard, with the vector side
as a `SegmentedProvider` (`src/segmented_vectors.rs`) over the segments'
images plus a tail image. A shard without an index path keeps a heap store
that never reaches disk.

## Publication recovery (foundation branch)

Published snapshots keep their epoch for their entire lifetime. Compaction
publishes a new snapshot and adopts it in both the document and vector legs;
a failed manifest write does not change the epoch of an existing view.

A manifest rename can succeed before the parent-directory sync fails. That
result is uncertain: the caller receives an error, but recovery may find the
new manifest. Cleanup retains every segment it references and retains staged
files when the manifest cannot be read. The catalog refuses a different
publication while that acknowledgment is unresolved, preventing a later write
from replacing the disk manifest using the older in-memory snapshot.

A catalog's first write puts an empty `segments.json` in place, synced, before
it stages a segment. Like a compaction, that needs a file system with hard
links. So only a catalog without a manifest and without a segment has published
nothing. A manifest that is missing beside a segment was lost, and is refused by
name like one that cannot be read (a link to a missing file, or a catalog root
linked to a missing directory, included) or does not parse: by the open, before
the catalog is served or the log is opened, and by every write. Taken for none,
it would make a WAL shard cut its log back to a catalog tip of 0, and make a
write remove published segments as leftovers. With the manifest restored every
row is served again.

Versions before this rule staged the first segment without a manifest. A shard
whose very first write was killed under one holds `segments/seg-00000001` and
no `segments.json`. That looks the same as a lost manifest and is refused the
same way, but there is no manifest to restore, and nothing in it was reported
as saved. So beside that one segment alone the refusal says what else to do:
copy the shard's files, move `segments/` aside, start the node and ingest
again. Any other segment tells that a manifest was there, or belongs to a
document source, and the refusal asks only for the manifest.

Do this only for a shard that never finished a flush or a seal. If a `Flush`
did save rows, the open refuses again with `segments/` moved aside, because the
live-doc overlay (`<index path>.live`) covers them, and changes nothing: put
`segments/` back. A seal set off by `--seal-tail-docs` with no `Flush` after it
can't be told apart. Its rows were not reported as saved either, but the
manifest would bring them back.

An append retry with the same segment id verifies its generation, positional
range, backend, partition metadata, and hashes of both its source and published
artifacts. It then republishes the same manifest to reaffirm durability,
without adding duplicate rows or advancing the epoch. Changed content refuses.
Compaction recovery continues to use its commit marker and rollback
protocol.

A process that dies between staging a segment and publishing it leaves a
directory the manifest does not name: under the segment's id, or under a
private name (`.tmp-<id>-<pid>-<generation>`) before the rename. It is never
adopted: the next append or row update that writes the id removes it, logs
its path and stages the segment anew from its own rows. It does so only for a
directory that nothing refers to:

- the manifest on disk is the one this catalog holds, belongs to the owner
  that is writing, and does not name the segment;
- the manifest copy a compaction cutover keeps for its rollback, where there
  is one, does not name it either;
- no running write is staging it. A write locks the directory it stages from
  its creation until the manifest names it or the write gives up. The lock
  goes with its process, and every process on the machine sees it.

Otherwise the write refuses, naming the directory and the reason, and removes
nothing. So does one that finds something other than a directory there.

A compaction of a shard's log lets go of its outputs while it catches up with
the shard, so no lock tells that they are in use. Their names do: they start
with `cmp-`, no other write takes such a name, and that compaction takes no
other.

These guarantees concern segment publication. They do not yet publish a
logical document version and all its projected rows as one transaction.

## Atomic row updates (foundation branch)

`SegmentCatalog::commit_rows` publishes new segments and retirements from sealed
segments in one manifest swap. It checks the caller's held epoch before staging,
resolves all retirement locations against that view, and refuses stale epochs,
unknown segments, out-of-range or duplicate rows, and reused output ranges.
New rows use fresh segment ids and positions after the existing set. Replacement
row counts may differ, including a retirement-only update with no new rows.

Retirement bitmaps get content-addressed filenames; existing bitmaps are never
modified. Staging copies one affected bitmap at a time. A newly published view
shares the unchanged open text/vector images and verifies its new bitmap, while
older snapshots retain their own masks and epoch. Both lexical and vector reads
of the new snapshot exclude retired rows; live corpus statistics use that same
mask. Reopen verifies the manifest and all referenced artifacts.

Before publication, a failed stage leaves the current manifest unchanged. After
an uncertain manifest acknowledgment, cleanup retains every referenced segment
and bitmap. The in-memory catalog refuses another row update until recovery
reopens the committed manifest; callers must inspect that result rather than
assuming the failed attempt had no effect. Unreferenced files may remain when
disk state is unreadable or an artifact's directory sync fails.

This is a storage primitive over sealed segments. Its epoch check serializes
clones sharing the catalog's update lock, not independently opened processes;
the owner must fence those writers. It does not coordinate mutable node tails,
accept source versions, authorize retirements, retain logical retry decisions,
or return searchable receipts. The document publisher must still connect those
contracts and activate the verified snapshot in every serving search path.

Validation passed 551 unit tests, 807 tests across 140 integration targets,
13 embedded tests and two IVF adapter tests. All five iOS/Android compile
targets, the protobuf contract comparison, vendored-contract check, examples
and formatting passed under an 8 GiB aggregate cgroup limit with swap disabled.
The new regressions exercise both search legs, pinned snapshots, retirement-only
updates, invalid metadata, concurrent epoch checks and recovery after an injected
failure following the manifest rename. These are local storage tests, not a
source-to-search transaction or fleet deployment proof.

## The node's segmented shard

Local document ids are one positional space: segment `i` covers
`[base_i, base_i + rows_i)` in catalog order and the tail starts where the
last segment ends. Every read routes a document id to its part; every
aggregate (document count, total length, df) sums the parts, so global BM25
statistics are exact across segments. Column dictionaries are the one place
a union needs state of its own: each segment's facet, map-key, and map-value
ordinals are local to its file, so the shard keeps one global dictionary per
column (byte-sorted over the sealed parts, with the tail's new values after
it) and a remap from each part's ordinals. Callers see global ordinals
everywhere, so filters, facets, projections, highlights, and prefix
expansion work unchanged over a segmented shard.

Block-max pruning survives sealing: a term's impacts across the sealed
segments chain into one `ImpactCursor` with cumulative block and level-1
numbering and per-part document bases. A term the tail holds has no impacts
until the next seal; the scorer takes its exact heap path for that query and
regains pruning on the next flush.

**Sealing.** A seal turns the tail into one new segment in three steps.
Under the shard's write lock the tail freezes into a read-only part and a
fresh tail starts after it (a cheap swap). With no lock held, the frozen
part's documents, live-bitmap slice, and — when it has vectors — its vector
image and FP32 rows are written, hashed, fsynced, and appended to the catalog
with one manifest swap; the FP32 rows are copied out of the exact-vector
sidecar under a read lock first, a sequential copy. Under the write lock
again the shard adopts the published snapshot. Queries serve the frozen part
throughout (it answers as the tail it was: exact heap path, global
dictionaries, positions, sentences) and ingest continues into the new tail.
Seals on one shard run one at a time; a seal that failed after freezing is
finished by the next attempt. The WAL is untouched by a seal: it changes the
on-disk layout, not the log's history, so reshard, replication catch-up, and
compaction read the same full-history generation they always did.

A `Flush` call of a client seals the tail, or refuses while documents of a shard
with vectors wait for theirs. The flushes that nobody asks
for leave or refuse a document that still waits for its vector
([docs/mutations.md](mutations.md) lists them). `--seal-tail-docs` (default 500,000)
bounds a segment: the ingest loop checks the tail between documents and
seals a full tail before applying the next one, so one long AddDocuments
stream produces segments of at most that many rows without waiting for the
stream's end (a vectors-only stream checks between batches). 0 seals on
flush only. A tail that holds both documents and vectors seals at the
bound only at a moment when the two counts agree: AddVectors has not yet
caught up with AddDocuments otherwise, and the seal waits for the vectors
rather than sealing a document-only segment they could never join, so a
driver that sends its rows in blocks (the rebuild driver's
`--ingest-block`) never waits longer than one block. A flush or a
compaction with disagreeing counts refuses by name at once (a segment's
artifacts cover the same rows); mapped ingest keeps them aligned. Vectors
that come after document-only rows were sealed are refused by name ("rows
are sealed in segments without vectors"), before anything is logged and
whether or not the shard has a calibration. That holds for `AddVectors` and
for a mapped row with a vector: the vector's segment would have to start at
a row that is sealed already, and a replica could not follow it. A mapped
row without a vector is taken. A documents-only shard seals documents-only
segments (no vector artifact); the catalog and its collectors accept them.

**A calibration over documents alone.** `ConfigureVectorBackend` may come
before or after a shard's first documents, and vectors may never come. On
a shard with a calibration a sealed document takes one place in the vector
index and one in the exact rows whether it has a vector or not. A search
skips a place without a vector; `Health.num_vectors` counts places, so on
such a shard it equals the documents.

The calibration is on disk when `ConfigureVectorBackend` returns, in two
files, and a call that cannot write one of them fails and leaves the shard
without a calibration, so it can be sent again. The manifest of the log
takes the dimension and the provider state, because a compaction and a
split build the vectors from the log under them. The manifest accepts them
until the log holds its first vector, whatever documents it holds; the
first vector of a shard without a calibration settles them in the same way,
before it is logged. No sealed image can carry the calibration while no
segment holds a vector, so the empty tail image at the index path carries
it. A flush writes that image again only when the calibration has changed
or the file is gone. A new image is written beside the old one and takes
its place in one step. A restart and a snapshot install read the dimension
and the calibration from the image, a compaction and a reshard child keep
it, and all of them count the same places as the shard did before. A start
also completes the manifest of a log that an earlier build left without the
state. A compaction of a shard without a log still refuses segments without
a vector image.

A calibration waits for a flush that is writing, because the rows of that
flush are in no segment until it ends. While a compaction rewrites the shard,
a first calibration is refused: the compaction puts a log and an index in
place that do not have it. Send it again when the compaction has ended. A
vector for a document that a flush has already taken comes too late, as one
for a sealed document does. The children of a split start with what the source
serves. A source can have lost its calibration to a restart under an earlier
build while its log still names it; its children then start without one, and
take the same calibration again as the source does.

### Memory for rows in no segment yet

A count of rows does not bound memory: a row takes what its text and its
vector take, and a process serves many shards. `--write-memory-bytes`
(config `write_memory_bytes`) is one limit over every shard of the process.
It counts, as rows arrive:

- the documents and vectors of every tail,
- those a seal is writing out, until its segment is published,
- a compaction's copy of the rows written while it runs,
- the requests and analyses each open ingest stream has in flight.

Unset, it is a quarter of the memory the process may use, which
`docs/mmap-vectors.md` defines under "Memory for scanning". That default is for
one process on a machine; several that share one are each given their part.

- **Past half of the limit** the largest tail that can be sealed is sealed
  while writes go on, one at a time, whichever shard it belongs to. Writes
  reach the limit only when they outrun the disk.
- **When vectors complete a tail** past that half, the tail is sealed then:
  with documents and vectors sent in turn there may be no complete tail to
  find a moment later. A tail under its share of a quarter of the limit is
  left to grow.
- **At the limit** a write waits for the seal. A stream first applies the
  documents it has in flight and takes no more meanwhile. Vectors for
  documents the tail holds are always taken, because those documents cannot
  be sealed without them. So is one document behind a vector without one:
  that tail can be sealed once a whole row follows.
  Documents behind a segment that was flushed without vectors can get none,
  so they wait for none and are sealed.
- **When nothing can be sealed** a write waits for as long as vectors that
  documents wait for keep landing on any shard. It is refused with
  `RESOURCE_EXHAUSTED` once none has for five seconds, and at once when no
  shard waits for any, as when the rows belong to shards that seal nothing: those with no
  index path, and those with vectors and no documents. The message says what
  holds the memory. Rows that a shard takes back from its log after a start
  can be sealed only once they all are back, so a write to another shard may
  be refused until then, and the message says so. Rows applied before the refusal stay; `Health` reports how many the
  shard holds (`document_slots`). A driver that sends blocks of documents and
  then their vectors to many shards at once needs a limit of about twice one
  block of each. A tail whose seal failed is passed over for the next largest.
- **A document larger than the whole limit** gets in once the tails before it
  are sealed. The limit can be passed by one document for each open stream.
- **A compaction** writes its copy out by itself, into another of its outputs
  each time the copies of all the shards in compaction take a quarter of the
  limit, and it reads the log a few megabytes at a time. The copy alone refuses no
  write. The outputs are in no manifest until the cutover: a run that fails
  removes them, and an open after a crash takes them back with the cutover.

`--seal-tail-docs` stays as the second limit, for how many rows one segment
may have. With many shards loading at once the memory limit seals each tail
smaller than that, and compaction merges the segments. A documents-only shard
that is to get vectors later has to be told so before its first document
(`ConfigureVectorBackend`), or a seal makes a segment they cannot join.

The rows are counted at what the allocator hands out for them, which
`tests/write_memory_count.rs` holds to the allocator's own count;
`tests/write_memory.rs` loads many shards at once. The
`turbovec_write_memory_*` metrics report the use, the tails sealed early and
the writes refused (`docs/metrics.md`). What the build of a compaction or a
reshard takes, and retained multi-resolution vectors, are outside this limit.

A sealed segment's vector image is served from its file through a memory
map by default (`docs/mmap-vectors.md`; `--vector-mmap=false` loads it into
memory instead); the tail image is owned, because it takes writes. A vector
index the shard created before its first document — a calibration, or
vectors ingested first — becomes the segmented provider's tail when the
catalog appears, so its rows seal with the documents.

The node's whole-shard live bitmap and exact-vector sidecar remain the
serving copies; each sealed segment carries its own slice of both for
compaction, split, and merge. Deletes after sealing go to the node bitmap
and the WAL, and compaction replays the WAL, so a segment's own bitmap is its
state at seal time by design. `CompactShard` reclaims them online
(`docs/mutations.md`).

`tests/segment_layout.rs` pins: two sealed segments plus a tail answer every
probe (df, live bitmap after a delete, facets, CEL ranges over the union
dictionary, sentence highlights, prefix expansion, phrases) bitwise as one
segment of the same rows, before and after reopening from disk; the tail
auto-seals at the bound; one stream longer than twice the bound
seals as it goes and every segment stays within it; and the union read
surface (df, postings, positions, sentences, the chained cursor,
dictionaries) equals one store, through a frozen part included.

## Unit of publication

One segment contains four row-aligned artifacts:

- a provider-owned vector image;
- product-owned exact FP32 rows;
- a BM25 image containing postings, columns, stored text, and lineage;
- a live-document bitmap.

`segment.json` records the generation, positional range, row counts, backend,
scoring fingerprint, analysis fingerprints, and full SHA-256 of every
artifact. `segments.json` names one immutable set of those segments. Opening a
set verifies every hash and row count before it can serve.

A mapped generation also publishes its binding in catalog format 2, independent
of whether any segment has rows. Format 1 remains readable; every segment must
agree on the complete binding. See [empty generation bindings](empty-generation-binding.md)
for atomic publication, compaction and old-reader behavior.

All segments in a set must use the same exhaustive, higher-is-better vector
contract and the same scoring fingerprint. Positional ranges may not overlap.
Stable product identity remains in document lineage rather than in those
generation-local positions.

The segments of a set name one analysis fingerprint for each text field that
their rows use. A segment without a row that uses the field has the
fingerprint 0 and agrees with any other, so a shard can start to use a field
late. Text whose rows named no analyzer has the fingerprint 0 as well, and it
agrees with no named one: the shard refuses the first row that would mix the
two. An open reads this from the BM25 image of each segment and refuses a
`segment.json` that says something else. A release from before this rule
refuses the whole set as soon as one segment names a fingerprint that another
one does not, so there is no way back to it for such a shard.

## Query exactness

A query snapshots one `Arc<OpenedSegmentSet>`, so an in-flight query cannot
cross an append or compaction publication.

BM25 first sums live document count, live total length, and live per-term df
across the complete snapshot. Every segment then scores with those same global
statistics and a tombstone filter. Vector search uses a per-segment live-row
allowlist. Both paths merge into one global heap ordered by score descending,
then document id ascending.

Deleted documents are removed from both membership and BM25 statistics. A
segment set never merges scores derived from local df or local average length.

## Append and compaction

`SegmentCatalog::append` copies artifacts to a temporary directory, hashes and
opens them, fsyncs them, renames the segment, writes the new set manifest
atomically, and only then swaps the live snapshot. A sealed segment is named
by its generation, the set's published epoch plus one (`seg-<generation>`):
monotone across seals and across a compaction cutover, which renumbers the
catalog and would otherwise let a fresh `seg-<count>` collide with a replaced
directory the closing flush has not retired yet.

`replace_many_for_compaction` accepts one or more dense outputs. Their shared
generation must be newer than every input and their combined row count must
equal the inputs' live row count. This permits a large compaction to remain a
set of bounded physical segments rather than rebuilding one large heap image.

`compact_wal_generations` is the blocking, quiescent worker entry point: it
replays one WAL hash bucket at a time, applies deletes and replacements from
the complete WAL, seals each partition as an all-live provider/BM25/FP32
segment, and publishes all outputs with one manifest swap. Its live-row
equality check assumes no writes land between the replay and the publish.

The online path is `NodeService.CompactShard` (`docs/mutations.md`): the same
bucket-bounded build (`reshard::compact_log`), but the outputs are staged
under the catalog root without a manifest (`stage_segments`,
`SegmentCatalog::open_staged`), a shadow shard over them with a fresh heap
tail tails the live log, and the cutover commits the staged set as the
catalog's manifest at an epoch past the live set's (`commit_current`) — the
tail-applied rows become the new shard's tail. The row accounting is explicit
rather than the quiescent check: the dense outputs hold the cutoff's live
rows, and the tail holds what the log added after it. The closing flush seals
that tail into one small segment and rewrites the whole-shard FP32 sidecar
and live bitmap dense; it also removes the commit marker and the replaced
segment directories. A marker found at open rolls the catalog back to the
manifest the cutover copied aside.

The node logs one vector or document row per routed WAL record. Replay rejects
a foreign record whose rows straddle buckets, so additions, replacements, and
deletions for an id remain in the same bounded replay unit. WAL bucket count is
the memory-control knob: more buckets create smaller physical segments without
changing query semantics. A compaction pins the shard's per-field analyzer
fingerprints on every output segment, so a bucket whose rows never carry an
optional field still records the field's identity and the outputs open as one
set.

Old segment directories are not deleted by `append` or
`replace_many_for_compaction`; reclaim them only after old snapshots have
drained and the accepted generation has passed its soak and backup policy.
`CompactShard` retires the directories it replaced in its closing flush,
since its rollback protocol covers the window before it.

## Segment summaries

`segment.json` carries a `summary` written at seal time from the sealed
BM25 image: for every integer column and every double column of the
shard's table, the least and greatest stored value and how many rows carry
one, over every row the segment holds (a row deleted after the seal keeps
counting; a range over a superset is still sound). A column with no value
in the segment is listed with `present == 0` and an inverted placeholder
range (the integer range inverted; `f64::MAX` over `f64::MIN` for doubles,
since JSON has no infinities). Facet and map columns are not summarized:
each segment's own dictionary already says which values it holds.

A summary describes the segment and never changes its contents, so a
segment sealed before summaries existed opens as it always did, with no
summary; a planner treats such a segment as one that may hold anything.
The summaries are what lets a query rule a segment out without opening
its images: a predicate whose range cannot meet the column's, or a
required column with `present == 0`, admits no row of that segment.

## Partitioned layout

A compaction normally seals one segment per WAL hash bucket, so a
column's values are scattered across every segment and a summary rarely
rules one out. `CompactShardRequest.partition_column` names an integer
column (timestamps included) and asks for the other layout: the live rows
in that column's order, cut into segments of at most `tail_bound` rows,
each covering one ascending value range, recorded as the summary's
`partition` (`lo..=hi` over that column) and as the set manifest's
`partition_key`. Rows inside a segment are in key order too, ties by
source id. Rows whose document does not carry the column, and vector-only
rows, follow in one or more unkeyed segments (no partition range, the
column absent) after the keyed ones.

The build runs in three passes and holds no more than one WAL bucket or
one output partition in memory at a time: the buckets replay once to
yield each live row's key and the cut; they replay again while each live
row's records are appended to a spill log per partition (a single-bucket
WAL generation under the work directory); each spill log then replays
into its image. A cut prefers a key boundary: a run of equal keys moves to
the next segment as a unit when it would overflow the current one, so
ranges are disjoint wherever the data allows, and only a run longer than
the bound is split, the neighbours then sharing that one key. Every output
declares the shard's full column tables, whether or not it holds a record
of each column, so the set opens under the node's configuration.

The online path is the ordinary one (`docs/mutations.md`): the staged
outputs, the shadow shard, the cutover, the closing flush. Rows that
arrive after the cutoff seal into an unordered tail segment; the manifest
keeps its key, that segment has no partition range (its column summary
still counts), and the next partitioned compaction folds it in. A
compaction without the column returns the shard to the bucket layout and
clears the key. Rejected by name before any work: a double or facet
column, a name that is not a column, and a column no document of the
shard carries. Global ids, lineage, statistics, and
every read path are unchanged by the layout; `tests/compaction.rs` pins
the partitioned outputs and their summaries against a shard built fresh
from the same rows.

## Control-plane execution

The authority schedules `COMPACT_SHARD`, `SPLIT_SHARD`, and `MERGE_SHARDS`
actions. A node worker reads its pending actions from `GetClusterPlan`, builds
and verifies the output, then calls `CompletePlacementAction`. The authority
checks generation, fingerprints, live-row conservation, and exact hash-range
tiling before it replaces the old replica records or publishes a topology.

The worker may run in the server process with `spawn_blocking` or in the same
private embedded/mobile process. Neither form requires another network hop for
the search data path.

## Source-owned catalogs

A catalog activated from a durable source projection uses manifest format 3 and
retains a canonical protobuf `SourceIndexOwner` (source history, logical index
key and collection). The owner is present even if the first accepted transition
is a deletion and no binding or segment exists. Format-1 and format-2 catalogs
remain unowned and readable; readers that do not know format 3 refuse it.

Only the owning source publication journal can advance this manifest. Generic
row commits, partition-key publication, staged compaction cutover and manifest
writers cannot remove or replace ownership. Index-only snapshot import/export
and legacy compaction refuse until coherent source-aware maintenance exists.
See [local source activation](document-writes.md#local-source-activation) for
recovery, local attachment checks and the remaining lifecycle work.
