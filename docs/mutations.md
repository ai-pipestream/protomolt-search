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
On a shard with a WAL the file holds the deletes up to the log's durable
point (`docs/resharding.md`): a flush that seals every row it finds makes
every delete before it durable, and a delete logged after a row that a flush
could not seal is held back until that row seals, because a crash before
then reopens the shard without the row and cuts the delete's record with it.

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
   `work_dir` overrides it; it must be on the index's filesystem, and empty
   unless an earlier compaction of this shard left it).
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
   through the node's own analysis backend, a few megabytes of the log at a
   time. Each time the shadow's tail takes its part of the write memory
   limit (`docs/immutable-segments.md`), it is written out as another staged
   output, so the tail stays bounded however many rows arrive during the
   build. The loop
   repeats until a pass consumes fewer than `tail_bound` records (default 256). Eight consecutive passes that do not improve on
   the smallest pass refuse with "writes outpace compaction".
5. **Cutover.** Reserve the commit gate, then wait for any seal in flight
   to finish. Ingest commits, deletes, replacements, binding changes and
   public flushes await shared permits asynchronously. Reads and analysis
   can continue. Prepare the remaining tail without the live shard's write lock.
   Fsync the live WAL and the shadow, then acquire the write lock and verify
   that the WAL's generation and high watermark still match the prepared tail.
   If writes advanced the WAL, release the lock and prepare the new records
   before retrying (16 attempts, then refuse with "writes outpace compaction").
   A generation change aborts. Once caught up, release the lock and, with the
   shard open for searches, write the commit marker, move the rewritten
   generation into `<index>.wal/` and swap `segments.json`. Acquire the lock
   again, verify the WAL once more, swap the state, bump the stats epoch, and
   release both locks and the reservation; a WAL that moved in between rolls the
   files back instead. Neither the disk nor analysis is waited for under the live
   shard's write lock. Queries that
   snapshotted the old state finish on it.
6. **Closing flush.** The call then runs `Flush`, which writes the new
   generation's images, removes the marker, and retires the replaced segment
   directories. Any `Flush` completes a pending cutover the same way. A
   flush that had synced the log before the cutover swapped it (the one
   `ReadWal` or a snapshot export begins with; a `Flush` call waits for
   the cutover) answers `ABORTED`, as does any flush a snapshot install
   swaps the log under, and the call is to be retried. A plain
   flush that meets a tail mid-row (documents ahead of vectors with some
   vectors present) refuses to seal; the closing flush instead leaves
   such a tail in place, documents ahead of their vectors included, for the
   next flush once the vectors land, and persists only the sealed rows'
   live overlay, without the deletes logged after the first row it left.
   When a flush during the run had acknowledged one of those deletes, the
   closing flush refuses instead and the cutover stays pending (see "A row
   caught between its two calls").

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
image); a compaction already running on the shard; no analysis backend; a
work directory that another compaction is using, or with something in it that
no compaction of this shard left there ("What an ended run leaves" below); a
work directory on another filesystem; a compacted store
whose field table or analyzer fingerprints differ from the shard's; a
snapshot installed during the run (the WAL rotates under the tail, and the
compaction aborts with the live shard untouched); a pending cutover whose
commit has not landed; a stale commit marker (below); a tail caught mid-row.

The stale-marker procedure below applies only on healthy storage without a
settlement file.
A stale marker is one CompactShard refuses as stale: it is on disk while the
node keeps serving with no cutover pending. The node leaves one only after a
marker write that failed and left a marker it cannot read or that is not its
own ("Crash safety"); otherwise something outside the node put it there. The
shard serves what its catalog published, and every Flush, seal, segment
publication, snapshot install and WAL read refuses while the marker is
there, so no row is acked that its rollback at the next open would drop. A
new run would write its own marker and manifest copy over the ones that
rollback reads. Resolve it by hand without restarting the node first, since
a restart rolls back to what the marker names (or refuses one it cannot
read) and can drop the rows written since: remove the marker and
`segments.json.pre-compact` (there is none when the cutover found no
manifest to copy), then `sync`, so a crash cannot bring the marker back. The
shard then flushes again and keeps every row it serves; a kept
`<index>.live.pre-compact` may stay, since nothing reads it without a marker
and the next open removes it. Segment directories the marker names that
`segments.json` does not list are not served; remove them too (a run without
a WAL refuses an unpublished `cmp-*` directory by name). A rollback that
panics in the running node is not this case: the panic ends the serving
process, no refusal is given, and the next open meets what the rollback left
as it does after a crash.

### A row caught between its two calls

A row appended as `AddDocuments` then `AddVectors` leaves the tail with more
documents than vectors until the second call lands. Until then a shard that
holds vectors takes no rows of another client, and vectors have to name the row
they begin at, also when a compaction has numbered the rows anew in between
([Writing data](manual/10-writing-data.md), "Documents and vectors in two
calls"). If all waiting documents are deleted, the node gives each a stand-in
vector, which it logs for copies and splits and which no search sees.
Compaction never waits
for the second call. What it answers depends on where the run is:

- **At the cut, on both paths:** `FAILED_PRECONDITION` naming the tail's
  counts, before anything is built or staged. The same request runs once the
  vectors have landed.
- **Past the cut, with a WAL:** the build does not refuse. The log tail
  carries the pair, the closing flush leaves a half-written row in the tail
  for the next flush, and a pair that straddles the cutover is answered as
  "Costs" below describes. Until that flush, the rows in the tail and the
  deletes logged after the first of them are in the rewritten log past its
  durable point: a crash reopens the shard without them, rows a flush
  before the cutover had acknowledged included. A delete or a replacement
  that a flush acknowledged during the run (a `Flush`, or the flush a
  snapshot export begins with) is not put at that risk:
  when one sits behind those rows, the closing flush answers
  `FAILED_PRECONDITION` and the cutover stays pending. The shard serves
  the compacted rows, and the next `Flush` that seals the tail completes
  the cutover; a plain `Flush` refuses a tail caught mid-row here as on
  any shard. A restart before then rolls back to the generation the run
  read, which holds that delete and the rows flushed with it. A pending
  cutover refuses `ReadWal`, a snapshot install and another compaction,
  and the run's work directory stays until the next compaction. Beside a
  writer that splits rows over two calls and deletes rows, with a periodic
  `Flush` or snapshot export, a run ends this way about as often as the
  cutover finds the writer between its two calls.
- **Past the cut, without a WAL** (the from-segments path): the tail is
  caught up by sealing it and a seal refuses a half-written row, so each
  catch-up seal and the cutover answer `FAILED_PRECONDITION` naming the
  counts or the missing vectors. The live shard keeps every row. A run
  refused there removes its staged outputs and its work directory, so the
  same request runs once the vectors have landed. A writer that
  appends in two calls has to be at a row boundary whenever such a run
  seals; mapped ingest appends both legs under one lock and is never caught.

**Rows that got the vectors of other documents.** Before vectors named their
row, those of one client could land on the documents that another one had left
without theirs, and every later document of the shard then had the vector of an
earlier one. The last documents still waited, so each `Flush` was refused. To
repair such a shard without losing a confirmed row:

1. Read the texts from `waits_for_vector` on, embed them, and send those vectors
   with `first_row`. Now a `Flush` keeps every row.
2. Save each document with a wrong vector once more, with its own vector. If it
   isn't known where the wrong ones begin, embed the stored text again and
   compare.
3. Name the old and new ids in one `CommitReplacements`, and flush.

Every other flush meets such a row too. A shard that sealed a document
without its vector takes no vectors any more, so only a `Flush` call does
that, and only on a shard that has held no vector:

| Flush | A document that still waits for its vector |
| --- | --- |
| `Flush` | refused naming the counts when the shard holds vectors, else sealed without a vector |
| the seal of a full tail (`--seal-tail-docs`) | stays open; the tail seals after the call that completes the row |
| `ReadWal`, so a round of a live reshard or of a replica | stays open; the log is handed out up to the last sealed row |
| `ExportSnapshot`, and a copy of a shard to another node | stays open; the copy holds the sealed rows, and its manifest says how many it lacks (`unsealed_rows`) |
| an orderly shutdown with `--save-on-shutdown` | stays open; the log keeps it, and the rows beside it, for the next start |

A shard waits for vectors once it has a calibration or holds one. Documents
on any other shard wait for nothing.

On a shard that has held no vector, a `Flush` call seals the documents without
them, and the shard's later documents wait for none. A client that adds
documents without vectors to a shard that can take some therefore calls `Flush`
once, after the first of them. Until then no reshard, replica or snapshot gets them, and every
start analyzes them again.

Such rows do not end by themselves: nobody but the client knows whether their
vectors are still to come. The shard names them in `HealthResponse.open_rows`,
with the first id, their number and the part that is missing;
`waits_since_unix_ms` says since when. A shard that holds vectors takes no other
rows meanwhile ([Writing data](manual/10-writing-data.md)). A copy or a
split that waits for them says at every try which rows those are, and goes on
at the first try after the vectors have come, or after the documents were
deleted. A live split cannot go on past a delete. Meanwhile the shard and its ready copies serve as
before; the copies lack those rows.

### Rows that wait over a stop

An orderly stop flushes every shard for the last time, those included that
the node agent placed. When rows stay open, the log keeps them with every
other write behind the last seal, deletes included. A note beside the log
(`kept-rows.toml`) names the last record, and the node says how many rows
that are.

A stop that can't keep every row, for example because the disk takes nothing any
more, says `ROWS LOST` on stderr with the number of rows and the first id, and
the process ends with exit code 1. The same holds for rows that no flush has
sealed when `save_on_shutdown` is off. Rows that an earlier stop has kept are
not counted: they come back. If the shard can't tell what the next start has,
the message says "up to" and asks you to look before you send a row again.
Confirmed deletes can be lost in the same way. The documents are then back after
the start, and `DELETES LOST` names their number and ids. A replaced document
counts as a deleted one.

The next start serves the sealed rows at once and counts the others: a
`Health` reply has the shard's old `document_slots` from the first moment
on. The node then adds the rows again in the background, in the order of the
log and under their old ids. Their documents go through the analyzer again.
Until all are back,

- a search does not find those that are still missing, and says so: its answer
  is partial and names the shard, or the search fails where a partial answer is
  not allowed ([query status](query-status.md#rows-that-are-coming-back));
- a write waits for them, so a vector sent at once still finds its document;
- a compaction and a snapshot install wait too, and `ReadWal` and an export
  hand out the sealed rows.

When the rows cannot come back, for example because the analysis server does
not answer, writes are refused as `UNAVAILABLE` with the reason, searches go
on, and the node tries again by itself, once a minute at the most. To go on
without the rows, remove the note while the node is stopped. The next start
then cuts them from the log, as after a crash.

After a crash there is no new note. The rows of the stop before it are still
safe until a flush seals them. A shard without a log
(`--wal=false`) cannot keep rows: the node says how many are lost. One that
holds no vector at all saves its documents.

### What an ended run leaves

A run that stops before its commit marker is written, one that gives up on
writes that outpace it included, removes its staged outputs and its work
directory. Three ends leave something: a killed process leaves both, a failure
past the marker leaves the work directory, and so does a closing flush that
refuses. Nobody has to clean up after them. The next compaction of the shard
does, once its checks have passed (no cutover pending, no commit marker on
disk) and before it builds anything:

- **The work directory** is cleared when it is this shard's: the default one
  beside the index, or one whose file `compaction-of` names the index path. A
  run writes that file when it starts. A run also holds a lock on its work
  directory, which ends with its process, and a directory that is locked is
  refused as in use. Anything else that is not empty is refused by name and
  stays.
- **The staged outputs** (`cmp-*` under the catalog, and the private
  directories they are written in) are removed when neither the live manifest
  nor the copy kept for a rollback names them. If one of the two cannot be
  read, nothing is removed and the run is refused.

A dry run removes nothing.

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

The cutover writes `<index>.compact-commit` before it renames anything.
Once the new generation's images are on disk, the closing flush persists
a second copy of the transaction description at
`<index>.compact-commit.settling`. Removing the original marker and
syncing its parent commits the new generation. The node removes the
settlement file and syncs its parent before acknowledging the flush or
retiring replaced segments. The superseded WAL generation stays as history.

With only the original marker present, open rolls the interrupted cutover
back to the generation it replaced. For a stale marker found while the
shard is still serving, see the refusal above. To roll back, the node
writes the manifest copy the cutover kept over `segments.json`, removes
every segment directory that manifest does not publish (the staged outputs,
whatever the new generation sealed, and staging temporaries), puts back the
live-docs sidecar the cutover kept, removes the rewritten WAL generation,
settles the marker removal using the same protocol and then retires the
manifest copy. A shard that has never sealed has no manifest until the
compaction stages its first output, which puts an empty one there; the
cutover copies that, and the rollback returns to it. When no row was live
there is no output and no manifest to copy: the marker records that, and
the rollback removes whatever `segments.json` is on disk instead (the
cutover's publication, or one a Flush of the new generation published
since), and with it every segment directory, so the catalog is again one
that has published nothing. A rollback interrupted before settlement runs
again on open. An open with neither marker nor settlement file retires
leftover copies as its last step, once everything it serves has opened, so
a refused open leaves them, and syncs the marker parent before it retires
them; a copy whose presence it cannot check (any error but "not found")
refuses the open there. A fresh shard with neither copy needs no cleanup.
A marker whose presence cannot be checked, one that cannot be read, one of
another format, one that records a manifest copy when none that parses is
on disk (a state the cutover never leaves), or a live `segments.json` the
open could not read refuses the open before the rollback changes
anything. From the rollback's first step on, a failure is a hard stop (a
panic), and the marker stays for the next open to run the rollback again.
The generation the rollback returns to is the one the shard was on, which
holds every row a Flush acked: the product's durability point is `Flush`,
and no Flush acks and no WAL read serves a record until the cutover
commits, nor while a marker is on disk with no cutover pending. Rows
ingested between the cutover and the commit are lost by a rollback exactly
as un-flushed ingest always is. The work directory is left for inspection
after a rollback, until the next compaction clears it.

The cutover keeps the live-docs sidecar it found as
`<index>.live.pre-compact`, a hard link taken under the seal lock:
every flush of the new generation replaces the sidecar by rename for that
generation's rows, and the link keeps the bytes the rollback puts back.
Without a sidecar to keep, the rollback removes any a flush wrote since. The
index directory must therefore support hard links; compaction probes for
them before it builds anything (a dry run does not) and refuses by name
where they are missing.

Before the marker nothing is published. A run without a WAL whose install is
refused there (the serving layout or snapshot changed, the catalog's
publication is uncertain, the sidecar cannot be kept, the manifest cannot be
read, or the manifest copy or the marker cannot be written) answers that
refusal and removes its staged outputs and its work directory, so the same
request runs once the cause is cleared; an uncertain publication is settled
by reopening the shard. A run with a WAL refused there does the same. Only
the kept sidecar and the manifest copy may stay (nothing reads them without
a marker, the next open removes both, and the next cutover replaces each one
it keeps; a cutover that finds no manifest keeps no copy, and its marker
ignores a leftover one), and the copy's temporary file
`segments.json.pre-compact.tmp-<pid>` after a write that failed, which
nothing reads and a run under another process id leaves alone.

A crash can also leave the marker's own bytes beside its final name, as
`<index>.compact-commit.tmp-<pid>`: a cutover writes them there before it takes
the shard's write lock, and renames them once its checks under it have passed.
Without a marker under the
final name nothing reads them, and the next open serves the generation the run
would have replaced, with every row and delete a Flush acked. That open removes
the file, unless a run at work holds the file's lock.

On both paths, a marker whose rename landed before its directory sync failed
counts as written and is rolled back at once, while the cutover still holds
its fences; left for the next open, it would make every Flush and seal
refuse until then. That rollback, like the one after a publication that
fails past the marker, leaves the work directory, and the shard goes on
flushing: the manifest on disk is again the one its serving catalog
published, or none on a shard that has never sealed. A marker on disk that
is not the run's own (the preflight refuses one already there and nothing
else in the node writes one during a run, so only something outside the node
could have put it there; the check is defense in depth) is left in place:
its rollback would restore the copies this run just wrote, or remove the
manifest if that marker records none. A marker that cannot be read is left
in place too, and a run without a WAL keeps its staged outputs and its work
directory after one, so the next run is refused by name. Either marker stays
on disk as a stale marker (above), for an operator to resolve before the
shard reopens. While any marker is on disk with no cutover pending, Flush,
seals, segment publication, snapshot installs and WAL reads refuse, naming
it, because the next open rolls the shard back to the catalog its cutover
found, or refuses to open if it cannot read the marker.

A failure before settlement starts leaves the cutover pending and a later
Flush can retry. Interrupted unlink and sync calls retry on the local
filesystem. An unexpected missing marker or an I/O error from settlement
stops further flushes, seals and exports. The pending commit continues to
fence compaction, snapshot install, segment publication and WAL reads. Old
segments, WAL generations and backups remain available. Once settlement
succeeds, failure to retire an unreferenced input is logged and the
committed generation can still be flushed and reopened.

A start that finds a settlement file finishes what a stop cut short. Everything
that a commit or a rollback needs is on disk before the file is made, and nothing
old is removed before the marker's removal is confirmed, so no row is missing:

| The file says | The marker | The start |
|---|---|---|
| no disk error, or is empty or begins with a zero byte, as a power cut leaves it | is there | nothing was removed: clears the file away and rolls back |
| no disk error | is gone | the commit or the rollback had ended: removes the segments that the live list doesn't name and the file, and opens |
| a disk error | either | refuses |
| anything else, as a file of an older build | either | refuses |

The commit or the rollback that gets a disk error notes it in the file, over its
first byte, and a start goes by that note, since a disk can confirm a folder later
that it failed to write. A process can be killed before it has noted the error. So a
start writes a new file into the folder before it has the folder synced: ext4, XFS
and btrfs refuse that once their journal has failed, where ext4 and btrfs confirm
the folder alone though the old name is still on disk. A file system without a
journal has no such memory; keep shards on one that has. A start that gets a disk
error itself refuses and doesn't note it, so the start after it goes on once the
disk takes the new file. If the disk is only full, make room and start the shard
again.

After a refusal keep all writers and automatic restarts stopped, preserve a copy of
the entire shard (including its WAL, work directory, marker, settlement file and
backups), and verify the storage independently. Restore a verified consistent
snapshot or rebuild from an authoritative source on healthy storage before resuming
service. Neither deleting the file by hand nor repeating a successful sync
establishes which state survived an error.

Crash durability requires a local filesystem with atomic namespace
operations, persistent hard links, and working file and directory fsync
barriers. A storage stack that loses previously confirmed writes, or a
platform without directory fsync, cannot provide this guarantee. A shard
that reported a storage error under an older build also requires offline
verification: it has no durable settlement record for that failure.

### Costs

- The build reads the whole log and re-analyzes every live document (one
  batch session per spec on the node's analysis backend); the tail's first
  pass reads the log's frames again to find the cutoff, later passes read
  only new frames.
- Peak disk is the old generation plus the new: the work directory holds
  the dense image (or staged segments) and the rewritten WAL generation
  until cutover, and the old image, catalog entries, and WAL generation stay
  until the commit retires them (the WAL generation stays until archived).
- The cutover holds the shard's write lock twice, for a moment each, and never
  while it waits for the disk. First it checks that the live WAL has not moved
  past the clock it is synced through and that the copies a rollback restores
  still match, and notes in the shard that a cutover is under way. With the
  lock free it then lands the marker, moves the rewritten WAL generation into
  place and publishes the manifest: four file or directory syncs with a WAL
  (the marker's directory, the WAL directory, the manifest and its directory)
  and three without, each durable before the next step. Searches go on with
  the old rows meanwhile, whose files stay until the commit. Under the lock
  again it checks the WAL, the fences and, without a WAL, the catalog and its
  overlay once more, and swaps the state. If something changed, it rolls back
  with the lock free and answers `ABORTED` or the fence's refusal. Everything
  else is synced before: the live WAL, the shadow's WAL, the sidecar's hard
  link, the manifest copy and the marker's own bytes.
- Writes wait from the last tail preparation to the swap, or to the end of the
  rollback, at the mutation gate; seals, exports and snapshot installs wait at
  the seal lock. What needs neither goes by the note in the shard: the last
  step of a flush waits, as does a split that wants the log's files, and a WAL
  read is refused as it is until the closing flush.
- No records or analysis run under the lock; all post-cutoff records are
  applied during unlocked tail preparation and reported in
  `tail_records_applied`. `write_lock_ms` is the time of both holds together,
  without any sync.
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
whose calls complete in a fraction of the run, tail records applied, the work
directory and the old generation gone, a second quiescent compaction ending
with no tombstones, every read path (lexical, dense,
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
