# Deletes, replacements, and compaction

Provider vectors, postings, columns, and exact FP32 rows remain immutable
within a generation. `NodeService.DeleteDocuments` records idempotent global-id
tombstones in one packed live-row overlay. Every lexical, vector, hybrid,
browse, facet, aggregation, fetch, parent, and exact-rerank path consults that
same overlay. `TermStats` subtracts deleted postings and lengths, so distributed
BM25 still uses global statistics for the live corpus.

An update is append-then-retire:

1. Append the new document and aligned vector, receiving its new positional id.
2. Call `CommitReplacements(old_id, new_id)` on the owning product shard.
3. The node validates that both rows exist in every active artifact and the
   replacement is live, then atomically tombstones the old row under the shard
   write lock.

The appended row is queryable before step 2, so callers that require no
temporary overlap must keep it outside their application-visible selection
until the retirement commits. The RPC makes the retirement batch atomic; it
does not stage or publish the prior append.

Retries are idempotent. A committed replacement never mutates old postings or
provider bytes in place. Health reports live rows, deleted rows, and the overlay
revision. `Flush` persists `<index>.live`; snapshot generations use
`live-docs.bin`. Delete and replacement records also enter the bucketed WAL.

Deletion order does not affect earlier tombstones. The bitmap grows when a
newly deleted slot needs another word; deleting a lower slot cannot truncate
higher words. Regression coverage deletes rows across three words in descending
order, replaces another lower row, retries those deletes and verifies live
statistics, lexical results, browse, fetch and exact rescoring before and after
reopening. Older binaries could discard higher tombstones on a lower-row delete;
the fix preserves existing bits but cannot reconstruct bits already lost from
a persisted overlay. Such an overlay requires recovery from retained deletion
history.

Positional ids are scoped to a WAL generation. A compaction or a snapshot
install renumbers a shard's rows, so a client that holds ids across one and
then deletes or replaces by id would name whichever rows carry those ids
now. Every ingest response therefore reports the `wal_generation` its ids
belong to, and `DeleteDocuments` / `CommitReplacements` take an optional
`expected_wal_generation`: a claim that names another generation refuses
with `FAILED_PRECONDITION` ("stale WAL generation") instead of applying. An
absent claim is accepted as before; the guard needs a WAL, since an unlogged
shard has no generation to move.

## Compaction

`NodeService.CompactShard` reclaims a shard's tombstones online, on both
layouts: writes and reads continue for the whole run, and the cutover holds
the shard's write lock for the last few records only. It is unary and
long-running (the build re-analyzes every live document), so clients set a
deadline in minutes; the same entry point is `NodeServiceImpl::compact_shard`
for an in-process control-plane worker.

The shape is the live reshard's, in one process:

1. **Cutoff.** Under the read lock the node fixes `(WAL generation, high
   watermark)` and the row and tombstone counts, then fsyncs the log through
   that clock. Writes keep landing on the live shard. The cut sits at a row
   boundary: a tail whose documents and vectors counts differ (AddVectors
   has not caught up with AddDocuments) would build a bucket with more
   documents than vectors, which a segment refuses to seal, so the
   preflight refuses at once naming the counts ("A row caught between its
   two calls" below).
2. **Build.** `reshard::compact_log` replays the generation through the
   cutoff with its deletes and replacements applied and writes the dense
   all-live image under the work directory (`<index>.compact/` by default;
   `work_dir` overrides it; it must be empty and on the index's filesystem).
   The output is one sealed segment per non-empty WAL bucket, so the build
   holds one bucket's rows at a time. The replay also yields the old-to-new
   id map (`ChildImage::row_parent_ids`) and hands every live row to a sink
   that writes the **rewritten WAL generation**: the same records with dense
   new ids, tombstoned rows gone, the binding first.
3. **Shadow.** The outputs open as a second shard state whose WAL is that new
   generation: the outputs staged (hashed, fsynced, unpublished) under the
   live catalog root with a fresh heap tail, plus the dense FP32 sidecar
   assembled from the segments' rows.
4. **Tail.** With no lock held, the node fsyncs the live log, reads the
   records after the applied clock (incrementally: only new frames), and
   applies them to the shadow through the SAME functions ingest uses —
   `apply_batch_locked`, `apply_document_locked`, `delete_documents_locked`,
   `commit_replacements_locked`, `apply_binding_locked`. Appends get shadow
   ids and extend the id map; deletes and replacements map through it, and an
   id the map does not know is an error, never a skip; documents are analyzed
   through the node's own analysis backend in one batch per pass. The loop
   repeats until a pass consumes fewer than `tail_bound` records (default 256). Eight consecutive passes that do not improve on
   the smallest pass refuse with "writes outpace compaction".
5. **Cutover.** Reserve the commit gate, then wait for any seal in flight
   to finish. Ingest commits, deletes, replacements, binding changes and
   public flushes await shared permits asynchronously. Reads and analysis
   can continue. Prepare the remaining tail without the live shard's write lock.
   Acquire the write lock, fsync the live WAL, and verify its generation and
   high watermark still match the prepared tail. If writes advanced the WAL,
   release the lock and prepare the new records before retrying (16 attempts,
   then refuse with "writes outpace compaction"). A generation change aborts.
   Once caught up, fsync the shadow, write the commit marker, move the rewritten
   generation into `<index>.wal/`, swap `segments.json`, swap the state, bump the stats epoch, and
   release both locks and the reservation. Analysis never runs under the live
   shard's write lock. Queries that
   snapshotted the old state finish on it.
6. **Closing flush.** The call then runs `Flush`, which writes the new
   generation's images, removes the marker, and retires the replaced segment
   directories. Any `Flush` completes a pending cutover the same way. A
   plain flush that meets a tail mid-row (documents ahead of vectors with
   some vectors present) refuses to seal; the closing flush instead leaves
   such a tail in place, documents ahead of their vectors included, for the
   next flush once the vectors land, and persists only the sealed rows'
   live overlay.

The response reports rows before and after, tombstones reclaimed, tail
records applied (and how many under the lock), the write-lock hold and the
closing flush in milliseconds, the new WAL generation, the cutoff clock, the
layout, the stats epoch, and the partition column. `dry_run` runs the
preflight only and reports what a compaction would work from, writing
nothing.

`partition_column` names an integer column (timestamps included) and asks
for the partitioned layout on the segment layout: the outputs hold the
rows in that column's order, each covering one ascending value range at
most `tail_bound` rows long, with the rows that lack the column in a final
unkeyed segment (`docs/immutable-segments.md`, "Partitioned layout"). The
tail that arrives after the cutoff is sealed unordered as usual, and the
next partitioned compaction folds it in. An empty column keeps the bucket
layout; a request without it on a partitioned shard returns the shard to
the bucket layout. A double or facet column, a name that is not a column,
and a column no document carries are each rejected by name before any
work. A child of a segmented re-placement
split has no log to replay; cut its spill by the column at the split
(`docs/replay-from-segments.md`, "Cutting the spill") and it comes out
partitioned — and when such a child later needs the compaction (deletes
to reclaim, a finer cut), the same request runs the from-segments path:
the row source is the sealed segments, never the log and never the
analyzer (`docs/replay-from-segments.md`, "Partitioned compaction of a
catalog without a log"). That path keeps this whole contract — the staged
outputs, the cutoff at a seal, the tail caught up by the same seal ingest
uses, one manifest published at the cutover, the marker and the closing
flush — with `wal_generation` and `cutoff_clock` reported as 0, since no
log is rewritten.

Refused by name: an in-memory shard; a shard without a WAL whose catalog
does not qualify for the from-segments path (no sealed segments or no
generation binding — `docs/replay-from-segments.md`
has the path and its qualification); a generation that began with preexisting
state its log does not hold (a snapshot install's; compaction would drop the
image); a compaction already running on the shard; no analysis backend; a non-empty work directory or a leftover
staged segment (a run without a WAL removes its own work directory and
staged outputs when it stops before its commit marker is written, an install
the cutover refuses included; a run with a WAL leaves the work directory after
any failure past the preflight, and so does a run without one once its marker
is written); a work directory on another filesystem; a compacted store
whose field table or analyzer fingerprints differ from the shard's; a
snapshot installed during the run (the WAL rotates under the tail, and the
compaction aborts with the live shard untouched); a pending cutover whose
closing flush has not run; a stale commit marker (below); a tail caught
mid-row.

A stale marker is one CompactShard refuses as stale: it is on disk while the
node keeps serving with no cutover pending. Its cutover committed (a closing
flush that could not remove the marker) or never published (a marker write
that failed once the marker was in place), and the shard serves what
`segments.json` lists. Writes and flushes go on, so its rollback at the next
open ("Crash safety") would restore the manifest copy under a live-doc
overlay written since: rows flushed since can be lost, rows deleted before
the cutover can come back, or the open fails. A new run would write its own
copy over the one that rollback restores. Resolve it by hand without
restarting the node first: remove the marker and
`segments.json.pre-compact`, then `sync`, so a crash cannot bring the marker
back. Segment directories the marker names that `segments.json` does not
list are no longer served; remove them too (a run without a WAL refuses an
unpublished `cmp-*` directory by name). A rollback that panics in the
running node is not this case: the node stops answering and no refusal is
given.

### A row caught between its two calls

A row appended as `AddDocuments` then `AddVectors` leaves the tail with more
documents than vectors until the second call lands. Compaction never waits
for it. What it answers depends on where the run is:

- **At the cut, on both paths:** `FAILED_PRECONDITION` naming the tail's
  counts, before anything is built or staged. The same request runs once the
  vectors have landed.
- **Past the cut, with a WAL:** nothing refuses. The log tail carries the
  pair, the closing flush leaves a half-written row in the tail for the next
  flush, and a pair that straddles the cutover is answered as "Costs" below
  describes.
- **Past the cut, without a WAL** (the from-segments path): the tail is
  caught up by sealing it and a seal refuses a half-written row, so each
  catch-up seal and the cutover answer `FAILED_PRECONDITION` naming the
  counts or the missing vectors. The live shard keeps every row. A run
  refused there removes its staged outputs and its work directory, so the
  same request runs once the vectors have landed. A writer that
  appends in two calls has to be at a row boundary whenever such a run
  seals; mapped ingest appends both legs under one lock and is never caught.

### Why the log is rewritten

A snapshot install rotates the WAL to a generation whose manifest records
the image as `preexisting_*`: partial history, which `reshard` refuses. Had
compaction rotated the same way, a shard could be compacted exactly once,
ever, and never split, merged, or tailed by a replica afterwards. The
rewritten generation is full history — `reshard --split=1` over it rebuilds
the compacted shard, pinned by test — so every later compaction, reshard,
and catch-up keeps working. The cost is one pass over the live rows written
as records, and the superseded generation stays on disk as history until the
operator archives it (`docs/resharding.md`, retention).

### Crash safety

The cutover writes `<index>.compact-commit` before it renames anything and
removes it only after the closing flush has put the new generation's images
on disk; the old generation is retired after that. A marker found at open
(`recover_interrupted`) means the closing flush never ran (a stale one, left
while the node ran, is the exception: see the refusals above), and the node
rolls back: it restores `segments.json` from the copy the cutover kept (a
catalog that had no manifest is left without one if the cutover had not
published yet, and with an empty one if it had), removes the staged segments
and the rewritten WAL generation, and removes the marker — every rename
undone where it happened and skipped where it did not. The generation it
returns to is the one the shard was on, which holds everything that was ever
flushed: the product's durability point is `Flush`, and the closing flush is
the first flush of the new generation.
Rows acked between the cutover and that flush are lost by a crash in that
window exactly as un-flushed ingest always is. The work directory is left
for inspection after a rollback and refused by name until removed.

Before the marker nothing is published. A run without a WAL whose install is
refused there (the serving layout or snapshot changed, the catalog's
publication is uncertain, or the manifest copy or the marker cannot be
written) answers that refusal and removes its staged outputs and its work
directory, so the same request runs once the cause is cleared; an uncertain
publication is settled by reopening the shard. A run with a WAL refused there
removes its staged outputs and, as after any of its failures, leaves the work
directory. Only the manifest copy and the temporary file of a write that
failed may stay; nothing reads them without a marker.

On both paths, a marker whose rename landed before its directory sync failed
counts as written and is rolled back at once, while the cutover still holds
its fences. Left for the next open, its rollback would restore the manifest
copy over every segment sealed since, and with a WAL the open would then
truncate those rows' records from the log as well. That rollback, like the
one after a publication that fails past the marker, leaves the work
directory. A marker on disk that is not the run's own (the preflight refuses
one already there and nothing else in the node writes one during a run, so
only something outside the node could have put it there; the check is
defense in depth) is left in place, and an operator has to resolve it before
the shard reopens: its rollback would restore the manifest copy this run just
wrote. A marker that cannot be read is left for the open too. Either one
stays on disk, so the next run refuses it as a stale marker. A run without a
WAL also keeps its staged outputs and its work directory; a run with a WAL
removes its staged outputs and leaves the work directory, as after any of its
failures.

### Costs

- The build reads the whole log and re-analyzes every live document (one
  batch session per spec on the node's analysis backend); the tail's first
  pass reads the log's frames again to find the cutoff, later passes read
  only new frames.
- Peak disk is the old generation plus the new: the work directory holds
  the dense image (or staged segments) and the rewritten WAL generation
  until cutover, and the old image, catalog entries, and WAL generation stay
  until the closing flush retires them (the WAL generation stays until
  archived).
- The write-lock window includes the live WAL fence, the shadow WAL fsync,
  the marker, three or four renames, and the state swap. No records or analysis
  run under that lock; all post-cutoff records are applied during unlocked tail
  preparation and reported in `tail_records_applied`, with lock duration in
  `write_lock_ms`. Earlier measurements of 13–39 ms with 18–90 records applied
  under the lock describe the retired algorithm; it could stall when analysis
  and a blocked ingest shared a runtime. The concurrent-write fixture still
  refuses lock holds above 500 ms.
- The closing flush costs what any flush on the layout costs: a segmented
  flush seals the tail rows into one small segment and rewrites the
  whole-shard FP32 sidecar. It is reported apart from the lock hold.
- Tombstones written after the cutoff are carried into the new generation
  as tombstones; the next compaction takes them. A quiescent compaction ends
  with `deleted_docs = 0`.
- Global ids change across the generation (positional). A cursor minted
  before the cutover refuses by name on resumption, and the
  `expected_wal_generation` claim above guards id-addressed mutations. An
  `AddDocuments` and `AddVectors` pair that straddles the cutover is
  answered with an old-generation id and a new-generation one; the row
  itself sits at the vector's id in the new generation.

`tests/compaction.rs` pins all of it on both layouts: a concurrent writer
whose calls complete in a fraction of the run, the lock bound, tail records
applied, the work directory and the old generation gone, a second quiescent
compaction ending with no tombstones, every read path (lexical, dense,
hybrid, facets, sorted browse, fetch, parents) bitwise equal by stable text
to a shard built fresh from the final set, a reopen from disk, the rewritten
generation replaying to the same shard, the cursor and stale-generation
refusals, distributed equal to monolithic beside an untouched shard, the
refusal table, the snapshot-during-compaction abort, the dry run, and the
rollback of an interrupted cutover.

The unit regression `cutover_analysis_allows_reads_and_includes_writes_during_preparation`
injects a committed write during final analysis, requires the live state to
remain readable during every analysis call, and verifies the cutover includes
the late write after retrying its watermark fence.
The persistent-write regression forces every attempt to receive another write
and verifies refusal leaves the live generation and every committed row intact.
Those writes deliberately bypass the commit gate to exercise the WAL fence.
A single-thread runtime test verifies a reserved cutover yields a public writer,
allows health reads, and resumes the writer after the reservation is released.
