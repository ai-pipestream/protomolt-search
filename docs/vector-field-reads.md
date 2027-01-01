# Field-aware vector membership and candidate scores

Every vector read names the exact vector field it reads: vector search, hybrid
search, dense query clauses, scans, membership, native candidate scoring and
original-FP32 candidate scoring. A request without a name is refused with
`INVALID_ARGUMENT`. Each shard declares one vector field: the name its node
was started with (`--vector-field`, or `vector_field` in the config file,
required for every shard). A [durable mapped binding](vector-binding-storage.md)
that names a vector field must name the same one. A bind whose vector field
differs from the node's setting is refused, a node does not start over a stored
binding that names another field, and neither name takes precedence. A node resolves the name under the same read guard that protects
membership or scores and refuses any other name with `FAILED_PRECONDITION`. A
grant on `semantic` cannot authorize a vector whose source path is `signal`
merely because its dimension matches. The binding's dimension is its embedding's. The provider and FP32 stores must
have the width the node stores for that dimension (the dimension itself, or the
Matryoshka active prefix when one is configured and fits); the first bind,
`ConfigureVectorBackend` and node start refuse any other. No read is served
from a store wider than the binding.

The node returns the actual `MappedVectorBinding` of a bound shard, including
on empty results. Membership, candidate scoring and scoped scans validate the
declaration and require all responding shards to agree on the complete
binding. A scan without a document view or field grant runs without receipts:
each shard still checks the name, but the coordinator does not compare the
shards' bindings with each other. A coordinator with a clustered TurboVec
collection reads it as the process-wide `vector_field` and refuses any other
name. `NodeConfig::default()`, which in-process and embedded construction start
from, declares `vector`; an empty name is refused.

## The embedding a vector field holds

A field name says where vectors are, not what they are. Each shard also
states the embedding its vector field holds (#392): the model, the
dimension, the similarity it was trained for, and whether its vectors are
unit length, with `--vector-embedding-model`, `--vector-embedding-dims`,
`--vector-embedding-similarity` (`dot_product`, `max_inner_product` or
`cosine`) and `--vector-embedding-normalize` (`true` or `false`), or a
`vector_embedding` table, top level or per `[[shards]]` entry. The serving
binary has no default for any of the four and refuses a shard that states
none, or only some.

- An unbound shard holds its vectors to the stated embedding as a binding
  would: a batch of another width is refused, and so is a vector that is not
  unit length when the embedding is normalized.
- A mapped bind must carry the same embedding the node states; a different
  one is refused with both named, and a node does not start over a stored
  binding that holds another.
- `GetVectorBackend` and `Health` report the embedding (`vector_embedding`):
  the binding's when the shard is bound, else the stated one. `Health` also
  names the field a bound shard's binding names (`bound_vector_field`).
- A node takes no copy of a shard whose binding names another field than
  its `--vector-field`, or whose vectors came from another embedding than it
  states. It asks the source's `Health` before it fetches the image, so it
  fetches none; the empty copy stays placed and not ready, the plan makes
  the copy elsewhere, and the node takes the image once it starts with the
  source's settings. An image it installs, and a placed copy it opens, is
  held to the whole binding: field, embedding and width.
- A source of an older release states neither the bound field nor whether
  it holds vectors, and its vectors record no model. A node of this release
  refuses its image when it holds vectors, but can't tell before the fetch,
  so it fetches the whole image again in every round. When upgrading,
  upgrade the node that leads each shard first, so that a large shard is
  not sent round after round for nothing.
- A relay, a dense query, a dense quality profile, a dense execution policy
  and a profile measurement hold every shard to one embedding. Shards that
  state different ones, or one that states none beside one that states
  one, are refused with both named; a profile or policy whose
  `embedding_model` is not the shards' model is refused, and so is one over
  shards that state nothing.

### The shard records its embedding

A shard's segment catalog records the embedding at its first seal of
vectors, in the same manifest that publishes them, and its log names it
too. A node that states another embedding, or none, does not open a shard
that records one; a snapshot of another embedding does not install; a
shard that holds vectors and records nothing does not open at all, since
which model made its vectors cannot be shown.

### Recording the embedding in a shard built before the record

A shard sealed before shards recorded the embedding holds vectors and no
record. Rebuild it, or, when the model that made its vectors is known for
certain, write the record with the node stopped:

```text
pipestream-search record-embedding --index=<index path> --model=<name> \
    --dims=<n> --stored-dims=<n> \
    --similarity=dot_product|max_inner_product|cosine --normalize=true|false
```

Every value is required and is written as given. **Nothing can check the
name against the vectors: a wrong name makes every later answer wrong
without any sign.** The shard then opens under that name and refuses every
other, so take the four values from how the vectors were made, not from
what a node was started with. `--stored-dims` is the width of the vectors
the shard stores: `--dims`, or less for shortened vectors; a width the
shard's vectors don't have is refused, since no setting would open the shard
after it.

- It refuses while another process on this host has any file of the shard
  open or mapped, read from `/proc`. Files are compared by device and
  inode, so a link, a `..` or a container's bind mount or volume of the
  shard's folder is seen; mappings by inode and the mapped file. A node in a
  container that keeps the shard on the container's own overlay layer is
  not seen: its files show the overlay's device. Run inside a container,
  the command sees only that container's processes. A process that has ended
  holds nothing, and neither does a kernel thread. One whose files it may
  not look into is refused when its command line, which anyone may read,
  runs like a node or is still empty because the process is starting, and
  named in the answer otherwise; run as root to look into it. Like a node
  runs the `pipestream-search` program, and any other with `--role` node or
  both, or without a role and with this shard as its `--index` or with any
  `--data-dir`. A renamed node that has all of this from a config file or
  its environment is only named, so read the answer. It does not see
  a node on another host that uses the same disk, so stop every node of the
  shard first. It runs only on Linux.
- It refuses while a compaction that was cut off has left its commit
  marker (`<index path>.compact-commit`): the next open settles it and would
  undo the record. Start the node once with its old settings, stop it, and
  run the command again.
- Two runs at once on one shard: the second is refused while the first
  holds the catalog.
- It refuses a catalog that records another embedding, a log that names
  another, a field binding that names another, vectors of another width than
  `--stored-dims`, a `--stored-dims` over `--dims`, and a shard without
  vectors.
- A record it wrote by mistake is corrected with `--replaces=<the recorded
  model>` and the right values. That works only while no seal has added
  vectors under the record: vectors a node writes under it make the model
  the node's too (the manifest's `by_operator` mark goes), and then only a
  rebuild changes it. A compaction that only moves sealed vectors keeps the
  mark; one that takes in vectors that were still only in the log takes it
  off. A copy made from the shard's image keeps it; a split or a merge makes
  new catalogs without it. A record a node saved is never replaced.
- A shard without a log that a node started once under the wrong name has
  a log now, empty, that names that model, and the command refuses because
  of it, naming the log's folder. Move that folder away first; it holds no
  row.
- The catalog manifest is replaced atomically, with the old one's owner
  and mode. A stop leaves the old
  manifest or the new one; run the command again and it records, or says
  the shard records that embedding already and writes nothing.
- It leaves the log alone. A split from a log that names no embedding is
  still refused.
- Each copy of a shard is its own index: run the same command, with the
  same values, on every copy. Copies recorded under different names never
  serve together: a node of the other model refuses to open the copy, and
  a search naming the other model is refused by it.

A node embedded as a library (`NodeConfig::vector_embedding = None`) may
state nothing; its vectors are then held to no model, no profile or policy
binds to it, and it serves no vector read (below).

### Every vector read names its model

A query vector is only comparable with vectors from the model that
produced it. Every vector read therefore names that model as well as the
field: `embedding_model` on `SearchRequest`, `HybridSearchRequest`,
`DenseQuery`, a boolean plan's dense leaf (`BooleanPlanDense`),
`VectorBitmapRequest` (membership), `VectorRescoreRequest` and
`ExactVectorRescoreRequest` (candidate scoring), `RescoreMatryoshkaRequest`
(Matryoshka tier rescoring), `StartShardSearch`,
`HybridShardRequest`, `ShardLegsRequest` (when its vector leg runs) and a
stream's `StartStreamSearch`. A read without one is refused with
`INVALID_ARGUMENT`. The node compares it, under the same read guard as the
field name, with the model its field holds: the bound shard's binding,
else the node's stated embedding. A different model is refused with
`FAILED_PRECONDITION` naming both, and so is any vector read on a node that
states no embedding, since its vectors' model cannot be confirmed. A
BM25-only leg request names no field and no model.

A clustered TurboVec collection answers reads that no product shard sees,
so the coordinator checks them itself: `with_clustered_turbovec(backend,
field, embedding, built_from)` takes the embedding the collection's vectors came from
(the serving binary takes it from `--vector-embedding-*` and refuses to
start a clustered collection without one), and a clustered Search, hybrid
leg, dense boost or rescore whose model is missing or differs is refused
with the node's errors.

The coordinator sets the model on the reads it sends itself (fan-out
search, rerank fetches, the dense optimizer's sweep) from its configured
`with_vector_field(field, model)`. An embedded shard states its embedding
with `EmbeddedShardConfig::with_vector_embedding`. The operator tools
that send vector queries (`v7_verify`, `cluster_sweep`, `leg_latency`,
`shard_timings`, `court_query`, `court_verify` and the others) require
`--embedding-model=<name>` and have no default; a tool that starts its own
nodes over an embeddings file (`court_ingest` without `--nodes`,
`wiki_shakedown`) also requires `--embedding-similarity` and
`--embedding-normalize`, as the node flags do.

## Selection and read consistency

All three operations carry the mandatory document view. Candidate scoring
removes out-of-range, deleted, duplicate and invisible rows before touching
vector payloads. A vector without document metadata cannot satisfy a restricted
view. FP32 logical-byte accounting and its per-shard limit apply to the visible,
live owned candidate set. FP32 candidate bookkeeping is proportional to the
requested owned slots rather than allocating a bitmap for the entire corpus;
the native provider retains its existing masked-search implementation.

Both scoring requests can require a physical stats epoch and incarnation. The
node checks that claim under its read guard before returning any response,
including an empty one. Responses carry the physical version, view fingerprint
and known-column flags. The coordinator validates those receipts before merging
scores, rejects unrequested IDs, duplicate ownership and nonfinite scores, and
requires the authority's referenced columns to exist somewhere in the admitted
shard set. Native scoring under a document view or a field grant contacts every
shard even when some have no candidate IDs, so empty shards participate in
binding and view validation. Without either, only shards that own a candidate
are asked.

A coordinator scoring call without an admitted read set captures one first and
validates it after fan-out. Query execution uses its existing root read set.
This detects concurrent changes; it does not provide historical reads or MVCC.
Exact scoring retains its contract that every requested candidate must resolve
exactly once. An invisible or absent candidate produces no node score, and the
coordinator refuses an incomplete exact candidate set instead of returning a
partial result.

The [scan protocol integration](vector-scan-views.md) adds opt-in initial
receipts to classic and streaming vector scans. The coordinator admits every
participating shard before using candidates. Private Query requests with field
grants and no document view now use this boundary.

## Authorization boundary and compatibility

Private coordinator execution requires `Use` on the requested vector field.
`Disclose` alone is insufficient. This operation produces a score rather than
returning the stored vector. The document view is supplied by trusted planning;
it and the returned binding are not authorization credentials.

Private Query and QueryStream enforce field grants across selection, projection,
inner-hit disclosure and revocation; public dense clauses name their indexed
field. [Document-restricted queries](document-query-authorization.md) are also
admitted on private shards. The clustered native-vector
provider currently lacks this product-field receipt contract and refuses scoped
scoring. Network delegation and direct-node authorization remain unfinished.
These internal APIs must not be exposed as an alternate authorization path.

Nodes and coordinators run the same schema: a request without a field name is
refused, and a coordinator requires scoring receipts from every product node of
a scoped read. Storage formats are unchanged, so this needs no reindexing. The
mapped binding and source-rebuild requirements are described in the storage
note.

## Evidence

`tests/vector_field_reads.rs` uses real gRPC nodes over segment catalogs. It
checks exact names versus source-path and body aliases,
public/private/deleted/vector-only rows, duplicate and foreign candidates,
filtering before FP32 byte limits, scoped/native score equality, complete empty
receipts and refusal after a deletion invalidates the admitted physical version.

The coordinator's `vector_field_read_tests` use two private nodes to verify field
Use versus Disclose, document selection, missing and incompatible bindings,
empty reads, missing version receipts and stale generations. They also assert
that public Query and QueryStream admission retain the mandatory document view
and exact field restrictions.

Validation on 2026-09-06 passed 470 library tests, 649 integration tests across
114 targets and 12 embedded tests (1,131 total), with one existing live-sidecar
conformance test ignored. All five Android/iOS compile checks, tests/examples
compilation, formatting and vendored-proto identity checks passed. Descriptor
comparison against `7fddc56` confirms exactly twenty additive fields with all
existing declarations unchanged. Source, build and test hashes were unchanged
through validation. No fleet benchmark, deployment or device-runtime test ran.

The [hybrid read integration](hybrid-read-views.md) extends these receipts to raw
hybrid legs and local fusion, with relay composition for the raw-leg route.
