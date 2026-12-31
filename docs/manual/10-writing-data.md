# Writing data

## Ingesting documents

`NodeService.AddDocuments` is a client stream, one document per message. A
document has:

- `text`: non-empty, at most 1 MiB.
- `analysis`: the spec. Absent means sidecar defaults; the native analyzer
  requires an explicit spec.
- `lineage`: optional `parent_id`, `group_id`, and the chunk's span in the
  parent's text.
- `fields`: additional indexed fields, each with its own analysis.
- `facets`, `numerics`, `integers`, `timestamps`, `geo_points`, `map_facets`,
  `map_numerics`, the typed column values.
- `quality`, `geography`, `materialize`: the derive-at-ingest specs.
- `cased_field`: the field receiving the body's cased identity.

Every column value is checked before anything mutates. An unknown name is
rejected naming the column and the flag that declares it; a field valued twice
in one document is rejected; empty facet values, empty map keys, non-finite
numbers, `INT64_MIN`, and out-of-range coordinates are rejected.

A few fields are filled by the node from its own configuration before the
document is logged: the phrase postings, the position and bigram field lists,
the sentence field list, and the collection name. On replay, a record naming
fields the node is not configured with is rejected by name.

The response reports how many documents were added, the shard total, the global
id of the first, and the write-ahead log generation.

## Ingesting vectors

`NodeService.AddVectors` takes flat row-major batches. Ids are assigned by the
server and positional. Coordinates must be finite. Batches apply in stream order
under the shard's write lock, so no search observes a partly applied batch.

Each batch that carries vectors names the embedding model they came from
(`embedding_model`). The node compares it with the embedding its vector field
holds: the mapped binding's, else the one the node was started with
(`--vector-embedding-model`). A batch without a model is `INVALID_ARGUMENT`; a
different model, or a node that declares no embedding, is
`FAILED_PRECONDITION` naming both. Replication and live split copies name the
source shard's model the same way.

### Documents and vectors in two calls

`AddDocuments` followed by `AddVectors` stores the two parts of a row one after
the other. In between, the documents wait for their vectors. The first vectors
of a stream therefore say which row they begin at:

1. `AddDocumentsResponse.first_row` names the first document of the call.
2. The first `AddVectors` message repeats it as `first_row`. If that row isn't
   the one that the shard's next vector goes on, the call is refused with
   `FAILED_PRECONDITION` and nothing is stored. If the row is there and only
   the documents before it still wait, the code is `UNAVAILABLE`: send the call
   again. That happens while several clients write the first rows of a shard,
   which takes documents freely until it holds a vector. On a shard where no document
   waits, vectors may go in without a name.
3. A writer that sends more documents before the vectors of its earlier ones
   names its own first waiting row as `AddDocumentsRequest.open_from`.

A name is refused after a crash that took its row away. The documents are gone then,
so send both parts again. `ABORTED` from any of these calls says that another
stream was being served: nothing is stored, and the same call can be sent again.

While documents wait on a shard that holds vectors, `AddDocuments` and
`IngestMapped` refuse the rows of anyone else with `UNAVAILABLE`. Usually the
other client is between its two calls, so send the call again. A `Flush` in that
moment refuses too, because a segment holds documents and vectors of the same
rows. **`IngestMapped` with a document and its vector in each message has none of
this:** both parts are stored together, and no writer waits for another one's
second call. Use it whenever several clients write to one shard. With two calls,
have the vectors ready before the first one: whatever a client does between its
calls, the others wait for it.

If a client is gone for good between its two calls, its documents go on waiting.
Nothing removes them from the primary copy by itself. (A copy that takes over from a
lost node is another matter: see below.) `Health` names the first of them
(`waits_for_vector`) and says since when it waits (`waits_since_unix_ms`). On a
shard that holds vectors, where they keep the others out, the metric
`turbovec_shard_held_up_seconds` shows for how long, and the first write refused
after five minutes puts a line in the node's log. There are two ways on:

- **Complete them.** Read the texts with `GetDocuments`, embed them, and send the
  vectors with `AddVectors` and `first_row` set to `waits_for_vector`. Any client
  can do that.
- **Give them up.** One `DeleteDocuments` call with the ids from
  `waits_for_vector.id` to the shard's last row. Once none of the documents of
  that `AddDocuments` call is live, the shard goes on. The rows stay hidden like
  all deleted rows, and a compaction removes them. On a shard that has no vector
  yet, leave out the rows of clients that are still there; the first vectors of
  such a client then get past the deleted ones.

A node can also be lost between the two calls, and another copy of the shard takes over.
That copy has no document that still waited for its vector, and it deletes the ones that
the lost node was just sending to it, if their vectors did not come. `AddVectors` for
such a row fails with `FAILED_PRECONDITION`. Send the document again, and then its
vector with the new `first_row`.

## Protobuf-native ingest

`NodeService.IngestMapped` takes your serialized protobuf messages as they
already are. The first message is a `MappedBind` with the descriptor set,
the message type, the plan fingerprint you reviewed, which text field is the
body, an analysis spec for every text field (`field_analysis`, required), and the
embedding the vector field holds (`vector_embedding`, required: model id,
dimension, similarity, normalize).
The node derives the plan again and rejects a
fingerprint mismatch naming both values. It also checks up front that the
shard declares every column the plan writes to, and names every gap in one
message.

Later messages are serialized documents. Each brings its vector, and the
document and vector append in lockstep under one lock. A document that fails
extraction fails the stream by position ("document 17: ..."), and no part of it
is applied.

The first bind pins the shard to the plan fingerprint, the body path, and the
materialize spec. A later bind must match. Changing the mapping is a
rebuild, not a rebind.

A chunked plan produces one row per chunk. Chunk-scope values land under their
plan names, and parent values denormalize onto every chunk row, so a filter reads
both with no query-time join. `IngestMappedResponse.added` counts rows and
`parents` counts source documents.

`SearchService.RoutedIngestMapped` is the product-level form: the coordinator
hashes each document's stable key into one topology generation and forwards one
ordinary stream per owning shard. The generation must be named explicitly; zero
is rejected, so an automatic retry cannot cross a reshard cutover.

The shard map must state `slot_offset`, the first global id, for every shard.
The coordinator asks each address which shard it is before it sends a
document, and names the shard again in each stream, so a node that is another
shard stores nothing. A write is refused:

- with `FAILED_PRECONDITION` when the map leaves out a first id, or when a
  node does not say which shard it is (a relay, or an older build);
- with `UNAVAILABLE` when another shard answers at a shard's address. The
  message names the shard, its address, and what the node there is.

Each shard stores its part of a routed write by itself, so one can refuse while
the others store theirs. The coordinator waits for all of them, until shortly
before the deadline of the call, and its error says in a `RoutedWriteFailure`
(in the details of the gRPC status) what each shard has: its part, nothing, or
not known. `UNAVAILABLE`, `ABORTED` and `RESOURCE_EXHAUSTED` mean that no shard
has stored any of it, so the same call can be sent again. After every other
error, send again only the documents of the shards that have stored nothing.
Look first for the ones of which it is not known. The error stays below the 8 KiB of
headers that gRPC for Java takes by default. So with many shards it leaves out their
messages, then their addresses, and above roughly 300 shards the whole
`RoutedWriteFailure`. The error then says only how many shards have stored their part,
not which. So look up all documents of the call before you send any of them again.

A write that ends with an error because its connection was lost can have been
stored all the same: only the answer is missing. Sending the rows again adds them
a second time, also under the same stable key. Look for them first, or delete the
ones that are there twice.

A direct `IngestMapped`, `AddDocuments` or `AddVectors` call to a node names
no shard and goes to the node that answers.

- Under a placement tree (`docs/placement.md`, predicate partitioning: the
  partition function is a filter-dialect predicate) the coordinator first evaluates
  the tree over the document's own columns, first match per level and the
  level's default when no predicate is true, then hashes the key inside that
  leaf's shards. The shard fills the placement column from the leaf it is
  pinned to (`--placement-leaf`). A direct `AddDocuments` on a node with the
  column declared must carry the value or arrive at a pinned node; anything
  else is rejected naming the column and the flag.

## Deletes and replacements

No value mutates in place. `NodeService.DeleteDocuments` records idempotent
tombstones for global ids in one live-row overlay that every read path consults.
Term statistics subtract deleted postings and lengths, so distributed BM25 uses
statistics for the live corpus.

An update is append-then-retire: append the new document and its vector, then
call `NodeService.CommitReplacements` with the old and new ids. The node checks
both rows exist and the new one is live, then tombstones the old one under the
write lock. The appended row is queryable before the commit, so a client that
cannot show both must keep the new id out of its visible selection until the
retirement commits.

Both requests take an optional `expected_wal_generation`. Positional ids are
scoped to a generation, and a compaction or snapshot install renumbers rows, so
a claim naming another generation is rejected with FAILED_PRECONDITION instead
of applied to whatever rows now include those ids. Presence matters, not the
value: generation 0 is a generation.

## Compaction

`NodeService.CompactShard` removes tombstones while writes continue. It sets a
cutoff clock, builds a dense all-live image from the log, tails the live log into
a shadow shard through the same functions ingest uses, and cuts over holding the
write lock only for the last few records. It also writes a rewritten
full-history log generation, so the shard remains splittable and compactable
afterwards.

- `work_dir`: empty selects `<index>.compact`. It must be empty or absent and
  on the same filesystem as the index, because the finished generation is
  renamed and not copied. A leftover directory from a failed run rejects the
  retry by name.
- `tail_bound`: records the final locked apply may take; 0 selects 256.
- `dry_run`: the preflight and counts only, writing no files.
- `partition_column`: an integer column. The rebuilt shard is ordered by that
  column's value, cut into segments of at most `tail_bound` rows with ascending,
  disjoint value ranges, and rows without the column go to a final unkeyed
  segment. Each segment's range is recorded in its summary, so a filter on that
  column skips entire segments (chapter 3). Empty keeps the bucket layout. A
  double or facet column, or a column no document has, is rejected by name.
  Rows that arrive after the cutoff land in the new tail unordered; the next
  partitioned compaction takes them in.

It is unary and long-running, because it re-analyzes every live document. Set a
deadline in minutes.

It is rejected by name on an in-memory shard, a shard with no log whose catalog
does not qualify for compaction from its sealed segments, a generation
that began from a snapshot install (its
log does not hold that history), a compaction or bulk build already running, no
analysis backend, a work directory that is in use or holds files that no compaction
of this shard left, or a work directory on another filesystem.

Global ids change across a compaction. A cursor issued before the cutover is
rejected by name on resumption.

## The write-ahead log

Each persisted shard keeps `<index>.wal/gen-NNNNNN/`: a manifest, a set of
bucket files, and a marker file. Records route to buckets by
`fnv1a64(id) >> (64 - bucket_bits)`, the same partition function a split uses,
so a split into at most `--wal-buckets` children hands each child a contiguous
set of bucket files with no re-hashing. `--wal-buckets` defaults to 64, must be
a power of two, and is fixed when the log is created.

A write is logged first and applied immediately after, under one lock. `Flush`
is the durability point and fsyncs the log before writing the index images. A
crash can leave a torn tail frame; replay ignores it and the file continues.

When the log can't take a write (a full disk, no free file, a failed write or
sync), the shard refuses it with `UNAVAILABLE` and stores nothing of it. Send it
again. Searches go on, and the shard takes writes again by itself once the cause
is gone; `HealthResponse.log_trouble` says why it takes none. A row that was
confirmed since the last `Flush` can still be lost in a crash, as ever.

Two rules follow:

- A shard without a log can serve, but can only be rebuilt, not split or
  merged. The log is the resharding input.
- The log stores raw float32 vectors inline, roughly the size of the raw
  embeddings. For a from-scratch bulk load, build the shard images offline and
  install them instead.

## Snapshots and bulk load

Bulk load is repository-shaped: build a segment-layout snapshot repository
once anywhere with the cluster's provider configuration, then install it with
`InstallSnapshotFrom` below. The legacy raw-image `NodeService.InstallSnapshot`
stream is retired and refuses with UNIMPLEMENTED; there is no single-image
install path. An image with a provider identity other than the shard's is
rejected, so scores stay comparable cluster-wide.

`NodeService.ExportSnapshot` publishes a shard's generation into an empty
directory (a NAS path is the intended use) with a `snapshot-manifest.json`
naming the provider descriptor, slot offset, collection, row counts, analysis
fingerprints, the log cutoff the image contains, and every artifact's size and
SHA-256. The copy runs under the shard's read lock: queries proceed and writes
wait.

`NodeService.InstallSnapshotFrom` pulls such a repository from a `directory`, an
HTTP(S) `url` (with `Range` resume and an optional bearer token), or a
`peer_addr` (that peer's `StreamSnapshot`). Every artifact is verified against
the manifest's size and digest before the live shard is touched. A size or
digest mismatch, a manifest digest other than `expected_manifest_sha256`,
another shard's slot offset or collection, or a layout this shard cannot adopt
is rejected by name, and no artifact is installed. The manifest's log cutoff is
where replica catch-up resumes.

After any install the log rotates to a fresh generation with a snapshot marker,
recording the image as pre-existing state. Such a shard serves normally but
cannot be resharded from its log.

## Segment layout

Every persisted shard uses the segment layout. A segment is four row-aligned
artifacts: the provider vector image, the exact FP32 rows, the BM25 image, and a
live-document bitmap, with a `segment.json` recording generation, row range,
counts, fingerprints, and the SHA-256 of every artifact. Opening a set verifies
every hash and count before it can serve.

Queries read every segment and the tail as one shard, with global statistics and
chained block-max cursors. `--seal-tail-docs` (default 500,000) seals a full
tail into a new immutable segment between documents; 0 seals on flush only.
`--write-memory-bytes` (default a quarter of the machine's or container's
memory) limits what the unsealed rows of all shards of a process take together:
the largest tail is sealed to make room, and a write waits, or is refused when
no tail can be sealed.
Sealed vector images are memory-mapped by default (`--vector-mmap=false` loads
them into memory instead).

## Collections

`[[collections]]` in the config file gives one cluster several datasets with no
shared state: each has its own shard set, topology, statistics, provider
configuration, analysis backend, and control plane. A node serves one collection
(`--collection=NAME`), checked at ingest, in the log manifest, and in health.

Names are printable ASCII, at most 128 bytes, with no whitespace, quotes,
colons, or slashes.

Resolution: with one unnamed dataset, an unnamed request is served and a named
one is rejected. With named collections and no `default_collection`, an unnamed
request is rejected naming the collections that exist. With a default, an
unnamed request gets the default. An unknown name is always rejected. An unnamed
request is not routed to a dataset it did not name.

Row counts are not summed across collections: `ClusterHealth` with no name on
a named set returns one entry per collection.

Reference: `docs/mutations.md`, `docs/snapshots.md`, `docs/collections.md`.
