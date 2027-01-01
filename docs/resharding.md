# Resharding design: log, split, merge, compaction

> **Note: AI-generated. Human review needed.**

This document describes how pipestream-search grows a live cluster: how
shards split when they get too big, merge when they get too small, and
how the log underneath makes both possible without re-indexing from the
source pipeline. It records the design lineage, the invariants, what is
built today, and what is deliberately deferred.

## Lineage

Live resharding is a well-trodden problem with one dominant solution
shape, visible in Solr's SPLITSHARD, Vitess resharding, CockroachDB
range splits, and HBase region splits:

1. **Snapshot** the parent shard at a known sequence point.
2. **Build children in the background** from that snapshot, partitioned
   by a deterministic doc-to-shard function, while the parent keeps
   serving reads and accepting writes. Children tail the write log from
   the snapshot point, each applying only the writes it owns.
3. **Swap atomically** by flipping metadata — a generation-numbered
   shard map at the coordinator — never by moving data mid-query. The
   parent drains and retires.

The key insight: **the write log is the mechanism; the swap is just
metadata.** Systems where the index is the source of truth struggle to
reshard. Systems where the index is a *materialized view of a log* get
split, merge, rebuild, and disaster recovery from the same primitive.

### Provider implications

For most vector indexes, such as HNSW graphs and IVF structures, native image
split/merge is painful because the structure is entangled. The current
implementation instead rebuilds provider images from raw vectors retained in
the WAL. The embedded TurboVec backend also has row-separable encoded data,
which can support a future encoded-row path without making that property part
of the product contract. Doc-partitioned BM25 postings are rebuilt from logged
documents. The shared requirement is reproducible provider configuration and
one scoring identity across the resulting shards.

## The pieces

### Write-ahead log (the mechanism)

Every persisted shard keeps an append-only log at `<index>.wal/`. The
log is a **folder of hash-bucketed segment files**, not one file:

```
<index>.wal/
  gen-000000/
    manifest.toml        # dimension, provider configuration, slot offset,
                         # generation, bucket geometry, format version
    bucket-000.wal       # framed records: [len][crc32][prost]
    ...
    bucket-063.wal
    markers.wal          # flush / snapshot markers
  gen-000001/            # created by a snapshot-install rotation
    ...
```

Every vector/document record is routed to
`bucket = fnv1a64(id) >> (64 - bucket_bits)`. Each bucket file is therefore a
pre-partitioned slice of the shard's history. This is log-level
pre-sharding: splitting does not re-partition the log because the log
was born partitioned.

Each record also carries one generation-wide logical clock. `ReadWal` merges
the bucket and marker files by that clock and exports an immutable flushed
prefix, which gives replica and child catch-up one exact resume point despite
the physical files. Routed mapped ingest additionally records the opaque stable
product key beside every vector and document row. Live resharding partitions by
`fnv1a64(stable_key)`, never by a generation-local slot id.

Writes are applied to the in-memory indexes first and logged
immediately after, under one lock — a failed apply must never reach the
log, or its assigned ids would be reused and the duplicate would poison
every replay. Durability is unaffected by the ordering: both sides are
volatile until a seal or a `Flush`, and each fsyncs the log BEFORE it
publishes a segment or writes the tombstone overlay, so every durable
index state has its log superset on disk. A compaction's catch-up, the
first publication of a binding and a generation rotation fsync the log
too; a seal does it with the shard lock released, but for a shard's
first binding. Per-file sequence numbers with
CRC framing; a torn tail from a crash is truncated on resume without
affecting other buckets.

A durable state is marked in the log by a `FlushMarker` carrying
`sealed_rows`, the rows the catalog seals once that state is published,
counted from the shard's slot offset. A marker is appended before a
sealed tail publishes its segment (the log is synced through it, with the
shard lock released, before the segment is published), at the end of a
`Flush` that leaves no row unsealed, after the snapshot marker of the
generation an install starts, and after the rows a compaction rewrote
into its new generation. The `Bind` of a shard that holds no row counts
as a marker for zero rows. Every row record before a marker is a row
below its count and every row record after it is a row at or above it
(vectors for rows already sealed without them are refused before they
are logged), so a delete logged after an unsealed row cannot be marked until that row
seals; the writer therefore puts a marker ahead of the first row that
follows any record no marker covers yet (a delete, a replacement, a
snapshot marker), which the next sync makes a durable point for the
records before it.

Recovery reconciles the log against the catalog at open: buffered
appends can outlive a process crash (kernel-cached pages need no fsync),
leaving the on-disk log ahead of the on-disk indexes, in some files and
not in others. The node finds the last marker whose `sealed_rows` is the
count its catalog seals, with every clock up to the marker's own on
disk, and cuts every record after it from every bucket file and from
`markers.wal`. What stays is clocks `1..=marker`, so the next append
continues without a gap. A delete or a replacement logged after the last
marker is lost with the rows logged after it, and one logged before it
is applied to the reopened shard again, because a seal does not rewrite
the overlay file. `Flush` writes that file without the deletes past the
marker in force and refuses with `FAILED_PRECONDITION` when a delete
logged before it began is still past that marker, which takes a row it
could not seal: a part an earlier failed seal left frozen ahead of a tail
caught mid-row. A compaction's closing flush, which leaves such a tail
in place, refuses the same way only for a delete an earlier flush
acknowledged. A flush that synced one generation of the log and finds
another at its end, because a compaction cutover or a snapshot install
swapped it meanwhile, answers `ABORTED`, and the caller retries (the
same from `ReadWal`, whose first step is that flush). `ReadWal` flushes first
whenever the log runs past the marker in force, and then hands out the log up
to that marker and the counts of the rows sealed there, so a reader never
gets a record that a reopen would cut. Its flush seals no document whose
vector may still come. Such a row stays in the tail with the rows beside it,
and the reader gets them with a later call: once the vector is there, or
once a `Flush` call has sealed the document without one.

After an orderly stop the clients do not send again what the stop could not
seal. The stop therefore syncs the whole log and writes `kept-rows.toml`
beside it, with the clock of the last record and the checksum of its frame.
The room for that note is taken when the log is opened (`kept-rows.toml.room`,
4 KiB), so a full disk does not keep a stop from writing it.
The next open cuts the log behind that record and not at the marker, and the
node applies the records in between once more before the log takes a new one.
They stay behind the durable point until a flush seals them: a reader of the
log does not get them, and another crash finds the note again. A note that
does not fit the log is ignored and removed. An older version leaves such a
one: it does not know the note, cuts the log at the marker and logs other
records at those clocks. A note that cannot be read stops the open, because
rows are at stake.

Damaged bytes (a wrong checksum, zeros) behind the last flush marker and behind
such a note end their file there: no flush that the log still shows confirmed
them. The open cuts the log at the marker, starts, and prints `ROWS LOST` with
the file and what is wrong with it, because clients may have been told that
writes after that flush are stored. Damage before the last marker or the note stops the open and
nothing is cut: what is lost there can have been confirmed. That is so also if
the flush of that marker failed and only the markers reached the disk, because
the log can't tell. To go on without the log, name its folder `.broken`, for
example `gen-000003.broken` for `gen-000003`: the next start then begins a new
log over all the rows of the shard's files, as below for a log that is gone. Only
deletes since the flush before can be lost. Don't move the folder away: an older
log can be beside it, from before a compaction or an image, and its row numbers
mean other rows.
The same holds for `sources.wal`, which has the original documents of the rows.

The damaged bytes can be the last marker itself. If its flush saved rows, the
catalog counts more rows than the marker before it has, and the open refuses. A
flush that saved only deletes leaves that count as it was, so the open also
compares the deletes before it cuts: a row that is deleted in the shard's files,
but not in the part of the log that would stay, was deleted by a flush that the
log no longer shows. The open then refuses, names the row and cuts nothing. Put
`markers.wal` back from a copy, or name the log's folder `.broken` as above; the
shard's files keep their deletes either way.

A log that holds no marker for the catalog's rows, and did not start
over exactly those rows, does not describe that catalog; the open
refuses and cuts nothing. That is what a log left behind looks like: the
log of a shard reopened with logging switched back on after rows were
written without it, or the old generation after a snapshot install
that crashed before it rotated the log. Name the stale log's folder `.broken` to
start a new one over the rows the shard holds.

**A log that was moved away.** `newest-log.toml` beside the logs has the number of
the one that the shard was in last. It is written at a start, also at one that then
refuses the log, and after each compaction, image and change of the log. If that
log is not there and an older one is, the open refuses, names both and changes
nothing; put the folder back, or name it `.broken`. An empty folder with that name
does when the log is lost. With no other log there, the next one begins over the
rows of the shard's files. A folder that is moved away before this version has
started the shard once can't be missed.

An image has no log and no such file: the shard that it is laid over begins its
next log and writes that number down. A backup of the shard's folder has the file
with its logs, so a shard restored as a whole starts as it was. If only its files
and logs come back and the newer `newest-log.toml` stays, the open refuses, because
it can't tell a backup from a log that was moved away. Remove `newest-log.toml`
then: the files and the log are of the same time.

**A log that is gone.** Versions before this one gave a log up when an append
failed: they renamed its folder to `gen-000003.broken` and went on without one.
When the newest generation is such a folder, the open begins the next one,
`gen-000004`, over the rows that the catalog has. It never goes on in the lost
log, nor in an older one, and changes no file of either. `reshard` refuses the
folder, and its WAL directory until the shard has been opened.

One case stops the open: a live log beside a newer lost one, for example
`gen-000000` beside `gen-000001.broken`. Older versions went on in such a log
after the loss, either in the one before the lost one or in a new one that got
the first number again because the other folders had been moved away. Then it has
the shard's last writes. The open passes over it only if `newest-log.toml` or a
lost log's manifest names it as an older one, with the id that it still has: a log
that was opened again takes another id with its next record. Otherwise the open refuses,
names both folders and changes nothing. The shard's log is the one whose files
were written last. Move the other folder out of the WAL directory, keep it until
the shard is back, and start again. If the log with the lower number is the
shard's, remove `newest-log.toml` too.

Copies of the shard stand in the lost log still. The new manifest therefore says
in `took_in` how much of that log the shard has. The open compares the lost log
with the segments, record by record: a document with the text, lineage, source
and columns of its row, a vector with the exact values, a delete with a row that
was shown to be the one that was meant and is deleted in the files too. The claim
ends before the first record that the files don't show, that can't be read, or
that is missing. It also ends before a document that has more text fields than
its text, or whose row has: the segments keep the words of such a field and not
its text, so they can't show that it is the same one. Nothing is claimed of a
log that began over rows (after a snapshot install, a compaction or an earlier
loss), and nothing after a compaction that was made without a log, because the
row numbers can mean other rows then. If the claim covers the whole log, the new
one also keeps the name of the shard's first log. `after_loss` in the manifest
names the lost folder, the clock up to which it was shown, and whether that is
all of it.

A copy that has more of the lost log than the claim covers can't go on in the new
log, and gets a full image. In a shard whose documents have several text fields
that is every copy that has one of them. An image is all files of the shard but
its log, for each such copy: 100 GB take at least 13 minutes at 1 Gbit/s and 80
seconds at 10 Gbit/s, and the disks at both ends can take longer. Until the image
is there and checked the copy keeps its old files, so it needs room for both, and
it stays ready.

**A log that can't be written.** Under the shard's lock, a write goes to the
log first, all its records at once, and then to the shard. If a record can't
be written (the disk is full, no file can be opened, a write fails), the
records of that write are taken back, the shard applies nothing, and the
client gets `UNAVAILABLE`: nothing of the write is stored, and it can be sent
again. The same holds the other way round: a write that the shard can't apply
leaves no record. Nobody reads the log between the two steps, because readers
of the live log take the shard's lock for its position and go no further. A crash
between them leaves records behind the last flush marker, which the next open
cuts, like every write that no flush has confirmed.

The log stays, and the searches go on. `HealthResponse.log_trouble` and the
gauge `turbovec_shard_cannot_log_seconds` say since when and why the shard
takes no write. Once a second the node tries whether the disk takes a file
again; a write that goes through ends the trouble as well.

After a sync that failed the kernel may have dropped what it could not write,
and it can call the next sync of the same file a success. It says so for each
file by itself, so a sync asks every file, also after one has failed. Neither a
flush nor a write is confirmed until each file whose sync failed is written anew:
copied, compared with the number and the length of the records its writer
wrote and with their checksums, synced, and moved to the place of the old one,
with the folder synced too. If records can't be read back they are lost, and
`log_trouble` says that. The shard still has every row in memory. So it writes
the next log beside the generations (`next/`), over all its rows and with the
whole lost log in `took_in`, seals the rows, and moves that log to its place.
Then it takes writes again, and copies get an image. A stop in between is no
harm: the next open takes the log in `next/` if the catalog has its rows, and
goes on from the last flush otherwise. Only a document that waits for its vector
can't be sealed. The log stays lost then, and a restart goes on from the last
flush.

The kernel tells a failed write also to the next process that syncs the file. So
a start that cuts the log back to its last flush, and can't sync a file after it,
writes that file anew in the same way. The start ends only if that fails too, and
the message names the file.

A client that lost the answer of a write can send it again: the next log of a
running shard knows how many rows of each call the shard has. The log that an open
begins after a loss doesn't, because rows can be gone, and refuses such a try.

An orderly stop on a full disk keeps the rows for the next start: the note
goes into a file whose room the log took when it was opened.

### Split and merge (replay)

The `reshard` tool replays the log offline and builds install images
(`.vector` plus a BM25 sidecar) and an updated shard map:

- **Split 1→N** (N ≤ bucket_count): child *i* owns a contiguous range
  of buckets. No repartitioning pass — the child's input is literally a
  set of bucket files. N > bucket_count falls back to re-hashing within
  buckets (correct, slower; bucket_count caps *cheap* split
  granularity).
- **Merge N→1**: replay the inputs' buckets together. Requires identical
  provider configuration and identical bucket geometry, enforced in code.

Children are built with the parent's provider configuration, so their native
scores share one identity. BM25 postings are
rebuilt from the logged document records; global df/avgdl re-aggregate
from `TermStats` at query time as usual.

- **Split by placement code** (`docs/placement.md`): `reshard
  --placement-column=<col> --placement-ranges=lo..=hi,...[,default]`
  assigns each logged row to the child whose code range holds the value
  its placement column carries, with no CEL at replay. Ranges may not
  overlap; the `default` child takes rows with no value or an uncovered
  code, and without one such a row refuses the split by id. Children keep
  the parent's full hash coverage, because routing under a tree is by
  code first and by hash inside the group.
- **Derived columns** (`docs/derived-columns.md`): every child keeps the
  declaration the log's manifest records; the re-placement split's
  `--derived-columns=<file>` writes the children under a declaration and
  `--derive=a,b` computes those columns on every row (a backfill of new
  columns, or a recompute of changed expressions), refusing by name a
  row already derived under the declaration or a column the sources'
  tables cannot feed.

### Snapshot installation

Bulk load goes through snapshot repositories: validate the provider and
scoring fingerprint, swap the segment catalog atomically, and recover
interrupted swaps at startup. The legacy raw-image `InstallSnapshot` stream
is retired (UNIMPLEMENTED); only the segment-layout repository form installs.
A node that installs a resharded image rotates its WAL to a fresh generation
and logs on from there.

A node can fetch such a repository itself
(`docs/snapshots.md`): `ExportSnapshot` publishes a shard's generation
to a directory with a hashed manifest that records the WAL cutoff the
image contains, and `InstallSnapshotFrom` pulls such a repository from a
directory, an HTTP(S) URL, or a peer node's `StreamSnapshot`, verifies
every artifact, and runs the same install. The cutoff in the manifest is
the clock replica catch-up (`replication::sync_once`) resumes from.

### Hot shard map and write barrier

The coordinator loads a versioned map (`--shard-map=file.toml`): a generation
number plus per-shard primary, optional replica, slot base, and stable-key hash
range. It polls complete newer maps and swaps one immutable `Arc`; an in-flight
query keeps the old snapshot, and every public `Query` response reports the
generation it served. A client may require an exact generation and receives a
precondition failure rather than silently crossing a cutover.

A shard is its collection and its first id. The map says which shard an
address is meant to be, and every call that writes to a shard or copies its
log names the shard in the `x-protomolt-shard-bin` metadata entry (a
`ShardIdentity`). A node that is another shard refuses the call with
`UNAVAILABLE` before it reads or stores anything, so an address that was
reused, or mistyped in the map, cannot put rows in the wrong shard. Routed
ingest therefore needs `slot_offset` on every map entry and refuses with
`FAILED_PRECONDITION` without it: the id a node reports for itself is no
stand-in, because the wrong node reports one too. A map with two shards at
one first id is refused as a whole.

First ids may change with a reshard or a rebuild. The map that states the new
ones is a new generation; writes to it reach the new shard, and a node that
still has the old ids at that address refuses them.

Routed ingest requires the old generation explicitly. Final cutover takes a
write barrier only on that routed ingest RPC, catches children through the
parent's last durable clock, verifies counts and scoring identity, writes the
new map durably, swaps it in memory, and releases writes. Queries never take
the barrier. If publication fails after the map is durable, writes remain
frozen; restart from the durable map or retry publication rather than reopening
the old generation and losing a tail.

## Invariants

1. **Split/merge only within one provider scoring configuration.** Inputs with
   different backend state are hard errors. Engine-version upgrades
   are a different mechanism (blue/green: rebuild all shards from the
   log, swap the whole map) — pleasingly, the same machinery applied
   cluster-wide.
2. **Ids are generation-scoped.** A reshard reassigns contiguous slot
   ranges per child. Global vector ids are internal addressing, valid
   within one map generation; external identity lives in the documents
   themselves (e.g. the court pipeline's opinion id + ordinal).
3. **The shard map is the id→shard authority.** Queries and snapshots
   are stamped with a generation; a flip is a metadata change, never a
   data move.
4. **Policy rule: a shard without a WAL can serve but can never be
   split or merged — only rebuilt from source.** Logging is therefore
   required for any shard that will ever be resharded, and defaults on
   for persisted shards.
5. **Reshard requires full history.** A generation that began with
   state its log does not contain — the image a snapshot-install
   rotation superseded it with, or the shard's contents when logging
   was enabled after data existed — records that state as
   `preexisting_vectors`/`preexisting_documents` in its manifest, and
   the reshard tool refuses it: a log-only replay would silently drop
   the preexisting state. Such shards serve normally; resharding them
   means rebuilding from source (or, later, an image-aware reshard
   that partitions the base image plus the log).

## Parent colocation

A split routes a lineage group by the one stable key every live chunk of
the parent agrees on, hashed in the same `stable_routing_hash` space online
routed ingest uses, so every chunk of a document lands on one child and later
keyed chunks follow it there. A group with no agreed key (unkeyed, empty, or
disagreeing chunk keys) falls back to bucketing by its `parent_id`, outside
that hash space, and its child clears the proof below. Unparented rows route
by their own key when keyed and by row id otherwise. A `parent_id` lives in
the source document's id space: any row that names one at all counts as a
lineage row, whatever positional id it sits at, and any such row in the logs
takes the re-partitioning path instead of whole WAL buckets (which route by
row id); a segmented split routes each bucket's rows the same way, with the
shared-key verdict pre-scanned across all buckets. Stable-key splits keep
routing by key (the live topology does), and placement splits by code; both
verify the result instead of assuming it. A vectors-only split replays no
documents, so lineage is unknown and its children seal `false`.

Every sealed segment records `parents_colocated`: true only when every row in
the segment carries the proof. A row carries it when it names no lineage
parent at all or arrived with a stable routing key; a raw lineage row carries
none, and the tail it joins seals into a segment that carries `false`. The
proof rests on routed ingest's convention, which no node checks: every row of
a lineage parent is sent under one stable key, and that key reaches one shard
for as long as the rows live. Under it a parent's rows share a shard. A
reshard child carries `true` only when all of its rows carry the proof and no
other child holds rows of its parents. Compaction sees one shard, so it never
restores a proof a sealed segment lost: a rebuild from the log carries `true`
only when the replayed rows carry it and every sealed segment it replaces held
it, and a rebuild from sealed segments carries the input set's. Rows that
never sealed are judged by the replay alone: a raw lineage row deleted and
compacted away before its tail seals leaves no mark, and once that tail seals
its segment keeps `false`. A snapshot restore keeps every segment's bit.

A collapse scan answers with the bit. The node reads it from the read guard
the scan holds, over every sealed segment, the frozen part and the tail, so
`SearchShardDone.parents_colocated` and `StreamSearchSummary.parents_colocated`
cover every row that scan could score. The answer speaks for that shard's rows
only: a raw row of the same parent on another shard clears the other shard's
answer, not this one. A shard without a segment catalog answers `false`.

A coordinator claims colocation for a collapse request
(`SearchResponse.parents_colocated`) only when every shard it consulted
answered `true`. Every lineage row on those shards then arrived with a routing
key, so under the convention above no lineage parent has rows on two of them;
rows keyed against the convention split a parent without clearing any answer.
A shard the placement mask skipped is left out and its rows are not covered:
they cannot match the request's filter, but a parent on a consulted shard may
hold rows there. A consulted shard that answered `false` or never set the field
keeps the claim `false`. One that never answers fails the request, or is left
out of an answer that may go on without it, and that answer claims nothing:
the claim stays `false`. A relay folds its children the same way and answers
its parent as one shard. The clustered vector path runs no shard scan and
always answers `false`.

Correctness never depends on the bit: `false` means only that nothing was
proven, and a coordinator may skip parent completion only when the claim is
`true`. No request skips anything on it yet; the claim is reported, and the
completion step that would read it does not exist.

## Compaction

Classic WAL truncation does not apply — the log is full history, kept
for replay. "Compaction" means collapsing history into a fresh base
image AND a fresh full-history log:

- **Online, per shard: `NodeService.CompactShard`** (`docs/mutations.md`).
  The node fixes a clock cutoff, replays the log through it into a dense
  all-live generation (one image, or one sealed segment per WAL bucket),
  writes the rewritten WAL generation from the same replay, tails the live
  log into the new generation through the ingest apply functions, and cuts
  over under a write lock that holds for the last `tail_bound` records.
  Writes and reads continue throughout. The superseded generation stays on
  disk as history.
- **Offline, one-child reshard.** `reshard --split=1` over a generation
  applies its delete and replacement records and writes a dense
  provider/BM25/FP32 image; install it as a snapshot repository with
  `InstallSnapshotFrom`. That rotation
  records the image as `preexisting_*`, so the result is not
  log-reshardable and cannot be compacted again from its log; it is the
  bulk-load shape, not the maintenance one.
- The rewritten generation is what keeps the shard reshardable: `reshard`
  over it rebuilds the compacted shard (pinned in `tests/compaction.rs`), so
  a compacted shard can be split, merged, compacted again, or tailed by a
  replica from its new generation. A replica compacts on its own; its
  primary's ids do not map onto a compacted replica, so a pair re-baselines
  after either side compacts.
- **Natural triggers:** when the live-row overlay crosses an operator-selected
  threshold (the control plane's `--control-compact-tombstone-ppm`), after a
  bulk-load phase completes, and after a reshard retires its parent.
- Bucket files keep compaction units small and independent.

## Cost

The log stores raw float32 vectors inline: roughly 1x the raw embedding
size on top of the quantized index (which is ~8x smaller at 4-bit).
This is deliberate — the space buys bookkeeping, not serving capacity.

### Bulk load recipe

Because of that 1x cost, a full-corpus build should NOT ingest through
the logged AddVectors path — logging ~100M raw vectors writes more WAL
than index. The intended shape for an initial build:

1. Build shard images offline (the harness / reshard machinery) with one
   provider configuration and scoring identity. Retain the original FP32 rows
   as each child's exact-vector sidecar when FP32 candidate reranking is part
   of the serving contract.
2. Install the image repositories onto the nodes with
   `InstallSnapshotFrom`. The WAL rotates to a
   fresh generation whose manifest records the image as
   `preexisting_*` — cheap, honest, and the log stays near-empty.
3. Live ingest from then on goes through the logged path; only the
   incremental tail costs WAL space.

The tradeoff is explicit: a post-install shard is not log-reshardable
(invariant 5) until image-aware reshard exists. For a bulk-built corpus
that is the right trade — resharding a freshly built corpus is better
done by re-running the offline build with a different N, which is
cheaper than any replay.

### Retention

Superseded generations (after a snapshot install or a completed
reshard) are history, not garbage. Policy: archive, never auto-delete —
a generation directory is self-contained (manifest + buckets), so
`mv gen-000000 <archive>/` is a complete archival. `wal_inspect`
reports per-generation record counts and bytes so the operator can see
what a generation is worth before archiving it. (Systems with an
acknowledged-prefix WAL truncate instead; our full-history model
archives whole generations at rotation boundaries.)

## Hitless split runbook

This path is intentionally limited to one append-only routed source. Legacy
rows without stable keys, deletes/replacements, a rotated WAL, incomplete hash
ranges, or mismatched scoring fingerprints fail loudly.

1. Build the stable-key baseline while the source keeps serving:

   ```bash
   cargo run --release --example reshard -- \
     --log=/data/source.tv.wal --split=2 --stable-routing \
     --out-dir=/data/next --slot-base=25000000 --slot-stride=25000000 \
     --analysis-addr=http://analysis:50051
   ```

   Give the children ids that no shard of the live map uses, here the ones
   above a source that starts at 0. Source and children serve side by side
   until the cutover, and the first id is what tells them apart. A child
   that would start at the source's first id is refused before the log is
   replayed.

   This emits child images and `live-cutoff.toml`. The source generation must
   have full history, a fully clocked WAL, and one stable key per live row.
   A row has one key: a vector that names another than its document came with is
   refused when it is sent.
   The baseline ends at the source's last flush, the point a restart of the
   source would go on from. It does not read the rows written since: they come
   with the live tail, each one whole, so nothing has to be stopped or flushed
   for the baseline. Flush the source first when it has taken many rows since
   its last flush: the baseline builds them faster than the tail brings them.
   A log that does not hold what the catalog beside it has sealed is refused.

   `--split=N` divides the whole hash space, so this baseline fits a source
   that covers `0..=u64::MAX` (the only shard of its map, or of its
   placement leaf). The live map must still state that range on the
   source's entry (`hash_lo = 0`, `hash_hi = 18446744073709551615`): step 3
   takes the range from the map, and a source entry without `hash_lo` and
   `hash_hi` is refused there, even when it is the only shard. For a source that covers a part of the hash space this
   tool has no baseline: step 3 refuses children that do not tile the
   source's own range. Split such a shard with the node agent's
   `SPLIT_SHARD` ([cluster-control.md](cluster-control.md), "Shard split"),
   which builds its baseline over the source's range.

2. Start the child images on disjoint ports. Copy the emitted shard map to a
   staging path and replace each `addr = "TODO"`; do not place this staging
   map at the coordinator's live `--shard-map` path.

3. Capture child baselines and run background catch-up as often as needed:

   ```bash
   cargo run --release --example live_reshard -- init \
     --source=http://old:50051 --cutoff=/data/next/live-cutoff.toml \
     --shard-map=/etc/protomolt-search/shard-map.toml \
     --children-map=/data/next/staging-map.toml \
     --state=/data/next/live.toml
   cargo run --release --example live_reshard -- catch-up \
     --state=/data/next/live.toml
   ```

   `--shard-map` is the coordinator's live map, read only: `init` takes the
   old generation and the source's hash range from it, and the children must
   tile that range.

   `init` also records the source's first id, and refuses a child address at
   which another shard answers. Every round names the source and the children
   in each call. When another node has taken one of the addresses, or the node
   there does not say which shard it is because its build is older, the round
   stops with an error, and nothing is recorded past the last whole round.

   A child gets whole rows. A round that runs while a writer is between the
   document of a row and its vector leaves the row open at the source and
   ends before it, and the next round goes on from there. When no vector is
   to come, delete the document. A live reshard cannot take a delete, so
   compact the source and build the children again from a new baseline.

   Rows that have only a vector or only a document keep their place among
   the others. A round flushes each child once, however often the source
   sealed. It flushes more often only where rows that lack a part follow
   rows that have it, because a segment cannot end that way.
   When nothing was written since the round read the log, it also compares
   the number of documents, which shows a row whose document is missing.

4. Cut over. This freezes only generation-7 routed writes, applies and verifies
   the final prefix, atomically rewrites the live map with the children in the
   source's entry (every other shard, the placement tree and the derived
   columns stay as they are), publishes generation 8, and releases writes. A
   live map that is missing, is not at generation 7, does not hold the
   source at the range `init` recorded, lacks a shard's `slot_offset`, or
   that the coordinator would not serve with the children in it (a child at
   another shard's address, for one) refuses before anything is frozen. The freeze does not reach a
   client that writes to the source node itself. When such a write lands
   after the final prefix was read, the cutover refuses, releases the freeze
   and keeps generation 7; stop that client and cut over again. It refuses
   the same way while a document of the source waits for its vector, and
   names the counts: send the vector first. After a delete
   or a replacement no further round is accepted, so build the children
   again from a new baseline (steps 1 to 3):

   ```bash
   cargo run --release --example live_reshard -- cutover \
     --state=/data/next/live.toml \
     --coordinator=http://coordinator:50050 \
     --publish-map=/etc/protomolt-search/shard-map.toml
   ```

Keep the parent generation through soak and backup. A cutover error after the
new map is durable deliberately leaves writes frozen; restart the coordinator
from that map before accepting writes.

## Status

Built and tested:

- Bucketed WAL with manifest, CRC framing, per-file sequence, a gapless
  generation-wide logical clock, torn-tail recovery, generation rotation, and
  server-streamed exact prefix reads.
- Crash reconciliation (cut by clock at the last flush marker for the
  catalog's sealed rows on open), log-before-images fsync ordering at
  seal and Flush, log-then-apply under the
  shard lock, refusal of writes while the log can't be written, and the
  full-history guard (`preexisting_*` manifest fields, refused by the
  reshard tool).
- Offline `reshard` tool: cheap split by bucket range, fallback
  re-partitioning, merge with provider-configuration/geometry checks, shard-map
  emission. Split-then-search reconstructs the parent top-k bitwise;
  merge reproduces the monolithic index including BM25 identity.
- Bucket-bounded segmented replay and atomic aligned-segment publication.
  Peak replay holds one WAL bucket rather than a whole child; global BM25
  statistics and vector/BM25 heaps still merge exactly. See
  [immutable-segments.md](immutable-segments.md).
- Stable-key baseline partitioning, incremental child tailing, durable
  checkpoints, final write barrier, count/fingerprint verification, and atomic
  live map publication.
- Versioned hot shard maps with request snapshots and generation requirements;
  stable-key routed mapped ingest.
- Automatic primary-to-replica WAL catch-up with durable per-pair cursors and
  idempotent crash-window reconciliation.
- Control-plane `SPLIT_SHARD` executed by the node worker
  (`docs/cluster-control.md`, "Shard split"): the ranged stable split of
  the source's own WAL, placed children, the live tail, an ingest fence for
  the final drain, completion with the children as primaries, and the
  source's retirement — the hitless split runbook above as one durable
  action rather than three tool invocations.

Deliberately deferred:

- **Image-aware reshard** — splitting a post-snapshot-install shard means
  provider-specific partitioning or rebuilding the base vector image, splitting
  the BM25 store by document, and applying its log; today such shards are refused
  rather than mis-resharded.

- **Delete/replacement migration during live split** — child catch-up
  refuses these records instead of inventing an unverified cross-generation
  tombstone mapping. Node-local compaction maps them through the replay's
  id map (`docs/mutations.md`); the N-way split does not yet.
