# Clustered TurboVec backend

## Boundary

Pipestream Search owns document ids, BM25, CEL, columns, parent lineage,
hybrid behavior, and the public result order. `turbovec-grpc` owns one
distributed TurboVec collection: calibration agreement, vector shard
topology, candidate scans, live-floor delivery, completion, and encoded row
movement. Unary provider searches retain the provider's global heap;
candidate-stream searches place the only ranking or parent heap in the
product coordinator.

The product calls that collection once. It never expands the vector node table
into its own fan-out. When an algorithm needs candidate control, stable labels
map back to product shard ownership without exposing vector shard placement.

```text
Search API
   |
   +-- BM25, filters, documents --> Pipestream Search shard nodes
   |
   `-- vector query --> clustered TurboVec adapter
                           |
                           +-- in-process CoordinatorService (default)
                           |       `-- gRPC --> TurboVec shard nodes
                           |
                           `-- tonic client --> standalone coordinator
```

The in-process transport invokes the generated coordinator trait on the
library service directly. It performs no localhost connection and no protobuf
serialization. The external transport sends the same request to the same
service implementation over tonic.

Both transports execute one bidirectional provider contract:

```text
product -> provider: Start, monotonic FloorUpdate*
provider -> product: CandidateBatch*, Completion
```

Candidate batches are packed stable-label and score records. Floor updates are
conflated and remain inclusive. A successful completion names the scoring
fingerprint, exhaustive-quantized quality contract, pinned topology
generation, and every completed shard. Cancellation, deadline, or a missing
shard terminates with `completed=false`; the product rejects an absent or
incomplete completion.

## Identity and exactness

Every vector row must carry a persisted `turbovec-grpc` label equal to its
Pipestream Search document id. Labels survive vector Split and Join even when
slots and vector shard ownership change.

Every product request sets stable-label ordering. The public total order is:

1. provider score descending;
2. stable vector id ascending.

Filters remain product-owned. Product shard nodes resolve CEL and geo filters
against their columns into packed stable-id bitmap ranges. Deletes remain
product-owned too: the provider holds no tombstones, so its collection keeps a
deleted row until the vectors are rebuilt. Before a read without a filter the
coordinator asks every product shard for its deleted-row count (one
`CheckBackendRows` call each, which also makes the check
[below](#a-backend-that-is-out-of-date)). While all are zero, every shard has
all its rows, and the shards answer for every entry of the record, the read
carries no filter. Otherwise it carries each shard's live rows as bitmaps,
one bit per row, and none past the rows recorded for the shard. The rows of a
product shard that does not answer are left out, because which of them are
live is unknown; the answer is then partial, or fails when the request refuses
a partial one ([query status](query-status.md)).

`None` means no provider filter; an explicitly present empty bitmap set means match nothing.
Small candidate-scoped rescoring sets use explicit labels instead. The
collection maps either representation to each vector shard's positional mask
before its scan. Product and vector shard boundaries do not need to match.
Unknown filter columns still follow the product's existing fail-loud typo rule.

The collection returns a result only after every vector shard reports
`completed=true`. It refuses an unlabelled shard whenever stable ordering or
filtering is requested. An optional initial floor is inclusive. A tie-complete
request retains every row at the final k-th score.

`tests/clustered_turbovec.rs` builds one calibrated corpus as:

- a monolithic embedded `VectorIndex`;
- a three-shard in-process `turbovec-grpc` collection;
- the same collection behind a standalone tonic server.

It requires identical protobuf results for ordinary vector search, filters,
parent collapse, all five hybrid modes, boundary ties, and failure cases.
Product and vector shard cuts deliberately differ. It also checks direct and
external transport health. FP32 candidate reranking is also parity-tested:
the collection selects stable labels and the differently cut product shards
read only their product-owned exact rows.

## A backend that is out of date

The labels are the row ids the product shards had when the vectors were
built. A compaction, a split or the install of another shard's snapshot
gives a shard's rows new ids, and the backend's labels then name other
documents. So the configuration records what each shard held, in
`built_from`, and every read checks it.

The record of a shard is its first id, how many rows it had sealed and a
SHA-256 digest over its sealed segments: the first row, the row count and
the image digests of each. The digest follows the rows and nothing else.

| Change to the shard | The record still holds |
| --- | --- |
| rows added, sealed later | yes |
| rows deleted | yes |
| the node restarts | yes |
| a copy made from this shard's snapshot takes over | yes |
| compaction, also one that drops no row | no |
| split: the children have other first ids or other rows | no |
| a snapshot of other rows is installed | no |

The coordinator sends the record with each shard's deleted-row count, with
each filter it has the shard resolve, and once more when a search has all
its reads. A shard finds its own entry by its first id. When the entry is
missing or the shard's rows are not the recorded ones, the shard is left
out like one that is away: the answer is partial, and names the shard with
`QUERY_ISSUE_REASON_BACKEND_OUT_OF_DATE` and a message that says to rebuild
the backend. A request that refuses a partial answer, and a cascade, fail
with `FAILED_PRECONDITION`. So does a word search with a vector boost when the
shard may hold rows it found. A shard that is renumbered while a search reads
it fails that search with `UNAVAILABLE`; the next one leaves the shard out.
A shard that is gone when it is asked for the last time cannot say whether
the rows it gave are the ones the backend meant. The search then runs again
without that shard and returns a partial answer. The check asks only the
shards behind the answer: one that the filter rules out by its
[placement](placement.md) may be renumbered without any effect.

The backend may hold rows of shards that this coordinator does not serve.
When no shard answers for an entry of the record, the backend is asked only
for live rows of the shards that are served, as after a delete.
A relay passes the record on to the shards below it, and one shard with
other rows leaves out all the shards of that relay.

A streamed query shows no row of a shard that was renumbered under it: every
provisional revision is read at the versions the query began with, and a
renumbered shard is no longer at that version. The stream then ends in
failure ([streaming query](streaming-query.md#completion-and-failure)).

Rows added since the build are not in the backend, so a vector search does
not find them until it is rebuilt. That is not a wrong row, and the check
does not report it. A backend that was given newer rows before `built_from`
was updated answers the same way: rows outside every recorded range are left
out, with or without a filter, and no search fails because of them. No answer
says so. A row that a word search finds has no vector score until it is
recorded: its id may name another shard's row in the backend. The
coordinator's `ClusterHealth` does: when `clustered_vector.rows`
is larger than `clustered_vector.recorded_rows`, the backend holds rows that
no answer has. Only an
FP32 `EXHAUSTIVE` query still refuses while the shards and the backend hold
different numbers of rows, because it certifies every row.

## Configuration

`built_from` is required, with one entry for each product shard that holds
rows: `first-id rows sha256`. A coordinator without one does not start.

```toml
[clustered_turbovec]
built_from = [
  "0 1048576 <64 hex digits>",
  "1048576 983040 <64 hex digits>",
]
```

The three values are `sealed_rows` of the shard's `Health` response. To set
the backend up, for each product shard:

1. Flush the shard and read `sealed_rows`, from the root of this repository
   because a node does not serve its proto files by reflection:

   ```bash
   grpcurl -plaintext -import-path proto \
     -proto ai/protomolt/search/v1/search.proto -d '{}' shard-a:50051 \
     ai.protomolt.search.v1.NodeService/Flush
   grpcurl -plaintext -import-path proto \
     -proto ai/protomolt/search/v1/search.proto -d '{}' shard-a:50051 \
     ai.protomolt.search.v1.NodeService/Health
   ```

   ```json
   "sealedRows": {
     "firstId": "1048576",
     "rows": "983040",
     "sha256": "<64 hex digits>"
   }
   ```

   Ask each shard at its own address. A relay reports no `sealed_rows`, so
   behind a relay ask every shard below it. A shard that has sealed nothing
   reports none.
2. Build the vectors from that shard, only of the rows `first_id` up to but
   not including `first_id + rows`. Rows written meanwhile have higher ids:
   searches leave them out until they are recorded, and `ClusterHealth` then
   shows more `rows` than `recorded_rows` under `clustered_vector`.
3. Write the reading from step 1 into `built_from`; the shard above gives
   `"1048576 983040 <64 hex digits>"`. If the shard was renumbered during the
   build it no longer matches this reading: every search leaves it out by
   name, and both steps have to be repeated for it.

Exactly one transport may be configured.

For an in-process coordinator:

```toml
[clustered_turbovec]
nodes = [
  "vector-a:50051 stable-shard-a 14",
  "vector-b:50051 stable-shard-b 11",
]
state = "/var/lib/pipestream-search/turbovec-topology.json"
```

Node-table entries use `turbovec-grpc` syntax:

```text
primary|replica1|replica2  stable-index-id  durable-generation
```

Durable state is required. Tests and disposable demos may instead set
`allow_ephemeral = true`.

For a standalone coordinator:

```toml
[clustered_turbovec]
coordinator = "http://vector-coordinator:50050"
```

Equivalent CLI options are `--turbovec-cluster-built-from` and
`--turbovec-cluster-nodes` (each one comma-separated list),
`--turbovec-cluster-state`, `--allow-ephemeral-turbovec-cluster`, and
`--turbovec-coordinator`. In a list, commas separate the entries and spaces
the parts of one:

```bash
--turbovec-cluster-built-from="0 1048576 <64 hex digits>,1048576 983040 <64 hex digits>"
```

A clustered backend holds one vector field for the whole process. The
top-level `vector_field` (`--vector-field`) names it and is required. A vector
read that omits the field is `INVALID_ARGUMENT`, and one that names another
field is `FAILED_PRECONDITION`.

## Product semantics over the stream

Vector `Search`, filtered vector `Search`, public dense selections, and
candidate-scoped dense boost rescoring use the clustered backend. Parent
collapse resolves lineage in batches from the owning product shards and keeps
the parent heap in the product coordinator. Global-rank RRF, score blend,
two-level RRF, cascade, and decomposed weighted-sum fusion all use the same
candidate stream. Two-level fusion reconstructs product-shard-local vector
legs from stable labels, so its intentionally partition-sensitive result still
matches the embedded backend even when vector shard cuts differ.

Cluster construction, append, persistence, Split, and Join stay on the
`turbovec-grpc` admin surface. This increment does not dual-write vector rows
from Pipestream Search ingest.
