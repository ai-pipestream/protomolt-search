# Replay from segments

A re-placement split moves documents between shards. It changes which
shard a document lives on and the placement code it carries, and it
changes no term of its analysis: the postings a sealed segment already
stores for the document are the postings the child needs. The first
splits replayed the WAL and sent each document's text back through the
analysis sidecar, which made the child build a re-ingest: on the 66M
document archive of 2026-09-06 that was about 3,700 documents a second
on one thread, the sidecar at a core and a half, the disks idle, six
hours for the six bands. This document describes the replay that takes
each document's analyzed data from the source segments instead, and
the year cut of the spill that makes a fresh split come out
partitioned so no compaction has to follow it.

## What a sealed segment stores, per document

The BM25 store of a sealed segment (`src/postings.rs`, the v8 container)
keeps, for each field of the field table:

- the doc-length table (one `u32` per row) and the field's total length;
- a directory of terms, sorted, each with a document run (`doc_id`,
  `tf`, occurrence start) and an occurrence run of `(start, end)`
  UTF-8 byte spans (`docs/highlighting.md`), when the file was written with
  skip runs (v5 and later; the archive is v8);
- for a positional field, a kind-7 positions section: one ordinal per
  occurrence, parallel to the occurrence run (`docs/phrase-proximity.md`);
- for a sentence field, a kind-8 sentence table per row
  (`docs/highlighting.md`);
- the field's analysis fingerprint.

Outside the fields: the stored body text and lineage per row, the
original protobuf source and document identity per row when the
document had them, the kinded column tables (facet dictionaries and
ordinals, f64 and i64 and u64 columns, geo points, map facet and map
numeric columns), the live-document overlay, the FP32 exact-vector
sidecar and the provider image (one row per vector slot), and the
segment's metadata (base label, rows, fingerprints, summary).

The WAL still carries the text of each document, and the transplant
changes what is persisted in no way: a later re-analysis under a new
analyzer remains a WAL replay.

## The transpose

The postings are keyed by term; the child build wants them keyed by
document. `FieldView::transpose` (`src/postings.rs`) walks the field's
directory once, in term order, and for each term's document run copies
`(doc_id, tf, occurrences, positions)` into flat arrays, then groups the
entries by document with a counting sort over the row ids (rows are
dense, `0..rows`). The result, `FieldTranspose`, materializes one
document's `AnalyzedField` on demand: its terms in directory order, the
tf and the occurrence spans from the runs, the ordinals from the
positions section when the field has one, the sentence table from the
kind-8 section when the field has one, and the length from the
doc-length table.

The bound is one field of one segment: every posting entry (16 bytes),
every occurrence (8 bytes), every ordinal (4 bytes), plus the row
prefix table. For a 350,000-row archive segment with about 200
occurrences per document that is about 1.2 GB for the body field, freed
before the next segment. A file without skip runs (v3, v4) cannot be
transposed cheaply and is refused by name.

## The replay

`reshard --from-segments` takes the same `--logs` as the WAL replay. Each
log names its generation directory; the catalog is the sibling
`<index>.tv.segments` of the log's `<index>.tv.wal`, refused by name when
it is absent (a source that was never opened has no segments to read). Before
anything is written the sources are checked:

- every source's WAL has no row past its catalog (the catalog's row
  count is the WAL's high watermark plus one): an unsealed tail would
  be lost, so the split refuses and names the source; flush it first;
- every source shares one BM25 field table, the same positional and
  sentence fields, and the same analysis fingerprint per field, and one
  set of column tables: a child is one store and cannot mix analyzers. A
  segment whose rows leave a field unused names no fingerprint for it and
  agrees with any;
- every source's BM25 files carry skip runs.

Pass 1 walks each source's segments in label order. Per segment it
transposes every field, opens the exact-vector sidecar and the
live-document overlay, and for each live row reconstructs the logged
document from the store (text, lineage, original source and identity,
every column value, the positional and sentence field names) and the
FP32 row from the sidecar. The placement tree is evaluated on the
reconstructed columns, exactly as the WAL replay evaluates it on the
logged ones. A live row that is a vector alone has none, so the split
refuses it by its id, as the WAL replay does (the splits by hash and by
placement ranges take such rows). The row goes to its child's spill: the
document and the vector as WAL records under the source id, as before, and
the transplanted fields in an analysis sidecar beside the spill bucket
(`analysis-<bucket>.bin`, one framed entry per row: field count, then
per field the terms with tf, spans and ordinals, the sentence table,
and the length). The spill's WAL half is what the child build has
always replayed; the sidecar is what replaces the analyzer.

Pass 2 is the segmented child build as before, one spill bucket at a
time: the bucket's WAL records replay into memory, the bucket's analysis
sidecar loads beside them (one bucket of rows, the same bound), and
`build_child` takes each document's fields from the sidecar keyed by
source id instead of calling the analyzer. A document without an entry,
or an entry without a document, is refused by name. The child's field
table, positional and sentence fields, analysis fingerprints, and column
tables are the sources' own, pinned before the first document.

What is copied verbatim: term spans, ordinals, sentence tables, field
lengths, vectors, column values, text, lineage, sources and identities.
What is recomputed by the build from the copied data: the child's
postings, dictionaries, skip runs, document frequencies, total lengths,
column dictionaries and summaries, the provider image (from the FP32
rows under the same calibration). The segments
have each row's stable routing key too, so a leaf with several shards
takes its rows by key, as from the logs. A row that came without a key,
or was sealed before segments kept them, refuses by id there (give the
leaf one shard).

The spill sidecar rather than a pull from the source at build time: the
build handles one spill bucket, whose rows come from every source
segment, so pulling would need every source's transpose resident or a
transpose per (segment, bucket) pair; the sidecar is written once while
each segment's transpose is resident and read once per bucket, and the
bound stays at one transpose plus one bucket.

## Cutting the spill by the partition column

With a hash cut, a child's segments each hold every year, and the
partitioned compaction (`docs/mutations.md`) has to rewrite the child
to give segment pruning a year range to skip. `--cut-column=year
--cut-rows=<n>` cuts each child's spill by the column's value instead:
a first pass over the sources counts rows per (child, value); the cut
points per child are chosen in ascending value order so that a cut
holds at most `n` rows, a run of one value moving to the next cut as a
unit when it would overflow (a run longer than `n` is split and its
neighbours share the value, as the partitioned compaction does); rows
without the value go to the last cut. The spill's WAL writer appends
each record to the bucket the cut names (`WalWriter::append_to_bucket`)
instead of the bucket the id hashes to, and the child build replays the
spill without the hash-routing check that a node's log is held to (the
spill is the split's own). Each sealed segment is named as partitioned
by the column, so its summary records the value range and the catalog
manifest carries the partition key: a fresh split comes out in the
layout a compaction would have produced, and the compaction step is
unnecessary. The answers are the same as the hash cut's: the same rows
with the same postings under the same shard statistics; only the
segment membership differs.

The first pass reads columns only (the transposes are not needed), so
it costs a scan of the column tables under `--from-segments`, and a WAL
replay of the columns under the log replay.

`--cut-rows` sets the child build's memory, not only the segment size:
the build replays one cut into memory at about 40-70 KB per row (the
document text, the transplanted spans and ordinals, the vector and the
FP32 row), so a cut of 300,000 rows is about 21 GB and a cut of a
million rows about 70 GB. On the archive (2026-09-06) a million-row
cut put 42 GB into swap on a 61 GB machine and was stopped; 300,000
rows per cut, about four segments per year in a band of eleven million
documents, keeps the build in memory, and segment pruning by year is
as sharp as with one segment per year.

## Memory: what is allocated and what is mapped

A transplant's resident set is not its allocations. Measured on the
backfill proof (2026-09-07: one 11-million-row source, the 1.95
million-row archive child built alone, 64 hash buckets of about 30,000
rows) inside a transient systemd scope with memory accounting:

| Run | Wall | Anonymous peak | Resident peak | Scope peak (cache included) |
|---|---|---|---|---|
| no limit, before the page release | 11 min 45 s | 2.8 GB | 34.9 GB | 55.3 GB |
| `MemoryMax=8G`, `MemorySwapMax=0`, before | 12 min 2 s | 2.8 GB | 7.9 GB | 8.0 GB (the cap), no swap |
| no limit, with the page release | 11 min 51 s | 2.8 GB | 14.9 GB | 26.7 GB |

The anonymous memory is the routing pass's transposes (about 2.2 GB
for the largest source segment) and one bucket's replay in the child
build (about 1 GB at 30,000 rows); everything above that is
file-backed: the source segments mapped and read once, the spill logs
written and read back, the sealed segments written. Under a cgroup
limit the kernel reclaims those pages and the run is the same job at
the same speed, so an 8 GiB budget with swap off holds the proof with
room, and the output is byte for byte the output of the unlimited run.

The page release keeps the footprint honest without a cgroup: after
each source segment is read the run drops its mapped pages
(`Bm25Reader::release_pages`, `ExactVectorStore::release_pages`,
`madvise(DONTNEED)` on a read-only file mapping) and asks the kernel
to drop the segment's page cache (`posix_fadvise(DONTNEED)`); after
each bucket is sealed it does the same for the bucket's spill files
and the sealed segment's files. The remaining scope peak is the spill
being written (dirty pages the kernel writes back at its own pace).

`--build-threads=<n>` seals that many buckets at once under
`--from-segments`: each bucket's slot range comes from the spill's own
row counts, so buckets build in any order and append in bucket order,
and the catalog is byte for byte the one-thread build's
(`tests/replay_from_segments.rs`). The build's memory is `n` buckets'
replays plus the backlog of sealed buckets waiting on the ordered
append; `--build-queue=<n>` bounds that backlog (default the thread
count, zero refused by name): a worker waits for backlog space before
claiming its next bucket, and the appender takes the results in plan
order. A finished bucket waits as its id maps (16 bytes a row), so the
backlog is cheap beside an in-flight replay, but unbounded it could
hold a whole child.
Workers already in flight can finish together after the queue reaches its
threshold. The maximum backlog is bounded by the queue threshold plus the
worker count, not the queue threshold alone.

`--build-memory=<MiB>` is a fixed 70 KiB/row planning admission estimate, not
an actual process-memory limit. It makes the budget rule a refusal instead of an
operator's arithmetic. After the routing pass, each child's spill
counts are on hand, and the build refuses by name — the budget, the
estimate, and the cause — when the largest bucket of a child to be
built (its rows x 70 KiB, the conservative end of the band above) is
over the budget, or when the thread count times it is. One thread
still replays one bucket, so the single-bucket rule applies at
`--build-threads=1` too. Nothing is lowered to fit: the operator
raises the budget, lowers the thread count, or cuts finer. The budget
does not account for wide protobuf/text/vector values, queued id maps, mapped
sources, or page cache. Without the flag, there is no memory-estimate admission check. Use the
operational cgroup limit (`MemoryMax=8G`, `MemorySwapMax=0`) to enforce actual
memory usage independently of this estimate.

The two passes do not overlap: a spill bucket takes rows from the
first source segment to the last (every row files to its child and
bucket as the routing pass walks the sources), so no bucket is
complete until the pass ends, and the per-bucket slot ranges that let
buckets seal in any order come from the spill's final counts. Both
seams would need a two-phase spill or per-bucket completion barriers
to move earlier; the bound is inside the build pass instead, between
the workers and the ordered appender.

There is no resume. An interrupted build leaves either a torn staging
directory (never adopted, `tests/derived_columns.rs`) or a partial
catalog, and the next run refuses a child whose catalog root already
exists, by name; the recovery is a fresh output directory (or
`--only-child` into one), which the byte-for-byte property makes as
good as a resume. Skipping sealed buckets would need a partial-catalog
adoption path that verifies each sealed segment's identity before
trusting it; nothing here needs it.

## Deriving columns on the way through

The rows a transplant reconstructs carry the declaration fingerprint
of the segment they come from, and the split rederives them under
`--derived-columns` with `--derive` (`docs/derived-columns.md`): the
inputs are the segments' own column tables, so a declaration reading a
column the sources lack refuses before any row moves, and a column
reading the stable key refuses a row that has none. The children's
tables are the sources' with the derived names appended, and every child
segment carries the declaration entry.

## Partitioned compaction of a catalog without a log

The children of a segmented split have no WAL: the spill logs build the
catalog and are removed. `CompactShard` on such a catalog compacts it
from the segments now (`src/compaction.rs`, the from-segments path;
`src/reshard.rs`, `compact_segments_partitioned`): the transplant above,
online, under the shadow and cutover contract of `docs/mutations.md`.
Anything less qualified keeps the old refusal by name — a catalog with no
sealed segment, one with no generation binding — and a catalog with a WAL replays it as before; the build knobs below
are the from-segments path's alone and a logged shard refuses them by
name.

The pieces that differ from the log replay:

- **The row source** is the sealed set as of a seal the run performs
  first (the cutoff): every field transposed per segment, the
  live-document overlay at the cutoff applied, and text, lineage,
  original protobuf source and identity, columns, and the FP32 rows
  copied; the analyzer never runs. Every segment must share one field
  table, one fingerprint per field it uses, one column table, one
  derived-column declaration, and one provider state; a difference is
  refused naming the segment. The outputs pin the tables and the
  declaration (the kind-15 entry) on every segment, and a node whose declaration differs
  from the catalog's refuses, naming both.
- **The cut** reuses the split's: `partition_column` is required (with
  no log there is no bucket layout to keep), the live rows are keyed by
  it and cut at `tail_bound` rows per segment through `ChildCutPlan`,
  the rows without the value, and those that are a vector alone, in one
  final unkeyed segment. The build takes the split's bounds — `build_threads`, `build_queue`, and
  `build_memory` on the request map to `SegmentCompactionOptions`: the
  cuts' slot ranges come from the spill's own row counts, so the
  threaded build appends in cut order and is byte for byte the serial
  build's (`tests/compaction_from_segments.rs`), and a plan over the 70
  KiB/row estimate refuses by name, nothing lowered to fit.
- **The tail** is caught up through the same seal ingest uses
  (`seal_tail_aligned`), never a log replay: writes that arrive after the cutoff
  land in the live catalog as ordinary unordered segments and the
  cutover re-bases them behind the dense partitions (a seal refuses a
  tail whose documents wait for their vectors, so a run that meets one
  refuses by name: `docs/mutations.md`, "A row caught between its two
  calls"); deletes and
  replacements after the cutoff translate through the build's id map
  into the new overlay, which stays the tombstone authority.

The cutover holds the `docs/mutations.md` contract: the outputs staged
under the catalog root hashed, fsynced, and unpublished; one manifest
published through the catalog's own commit (so the source-owner and
pending-publication fences apply, and a source-managed catalog is
refused at the preflight like any legacy mutation); the manifest backup
and the commit marker first (the marker carries `walless`, and its
rollback removes no log); the closing flush completes the marker and
retires the replaced segments. A crash before the marker leaves torn
staging that a retry refuses by name; a crash between the marker and
the closing flush rolls back at open to the manifest the cutover kept.
The response's `wal_generation` and `cutoff_clock` are 0 on this path:
no log is rewritten, and the catalog stays unlogged, so a later
compaction transplants it again and `reshard` still takes the source
catalogs of a new split.

## Reference

`src/postings.rs` (`FieldView::transpose`, `FieldTranspose`),
`src/reshard.rs` (`TreeRowSource`, `SpillCut`, the analysis sidecar,
`build_child` with transplanted fields, `BUILD_BYTES_PER_ROW`,
`compact_segments_partitioned` with `SegmentCompactionOptions`),
`src/wal.rs` (`WalWriter::append_to_bucket`), `src/segments.rs`
(`SegmentCatalog::publish_partition_key`), `src/compaction.rs` (the
from-segments path: `preflight_segments`,
`compact_from_segments`, the tail seal catch-up, and the
marker/`walless` cutover), `examples/reshard.rs` (`--from-segments`,
`--cut-column`, `--cut-rows`, `--build-threads`, `--build-queue`,
`--build-memory`), `tests/replay_from_segments.rs`,
`tests/compaction_from_segments.rs`.
