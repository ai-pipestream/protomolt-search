# Candidate lineage reads

`ResolveParents` reads lineage for candidate row IDs. It now applies the
planner's mandatory document view and optional admitted physical version under
one shard read lock. Hidden, deleted and unknown candidates are omitted;
duplicates collapse in request order. A document-restricted read cannot admit a
vector-only row, including through a negative predicate on a missing column.
An unfinished bulk document build refuses lineage reads.

## Explicit key selection

`ResolveParentsRequest.fields` selects `LINEAGE_FIELD_PARENT_ID`,
`LINEAGE_FIELD_GROUP_ID`, or both. An empty list preserves the old request's
meaning of both keys. Unspecified, unknown and duplicate enum values are invalid.
Responses echo the canonical ascending selection even when there are no rows.
Unselected key fields are zero and must not be interpreted as present values;
selected group zero retains its existing meaning for a row without lineage.

The coordinator's `lineage_key` helper requests exactly one key. Query collapse
uses it, so a parent collapse does not fetch or disclose a group key. The
existing `lineage_keys` helper still requests both. Each requested key requires
its own `USE` and `DISCLOSE` grant before node I/O, including for an empty
candidate list. These are exact `parent_id` and `group_id` column permissions;
neither grants the other. The independent raw `DocumentIdentity` disclosure flag
continues to govern that message, not explicitly authorized lineage columns.

## Read and response validation

Every reply includes the physical epoch/incarnation, canonical document-view
fingerprint and authority-column-known flags. A bound public Query's lineage
reads name the rows of the versions admitted before selection (`as_of`), so rows
added or deleted since do not change them; compaction or node replacement fails
the read ([queries under writes](query-read-versions.md#queries-under-writes)). Standalone lineage helpers validate complete
response versions but do not establish a multi-shard snapshot on their own.

The collector validates metadata, the exact field selection, zero values for
unrequested keys, requested candidate membership, and unique row ownership.
Legacy replies or a peer that ignores key selection cannot silently broaden the
result. Missing authority columns across all shards produce a generic policy
error. Candidate predicates are evaluated without a corpus-sized mask.

The clustered parent-collapse path uses the same collector and requests only
parent IDs. It keeps its owner-based candidate batching. Scoped reads contact
all product shards for the mandatory-column handshake even when a shard owns no
requested candidates. A relay serves `ResolveParents` by routing each id to
the child that holds it ([relays](relay-coordinators.md)).

## Identity and authorization limits

Stored lineage keys survive compaction and reopen. A row without stored lineage
still uses the existing high-bit-tagged row ID as its self-parent and group zero.
That fallback is generation-local and can change when compaction renumbers rows;
it is not a stable public document key. This change protects lineage reads from
using old row locators against new physical data; it does not replace the stable
identity and publication work.

Private [document-restricted Query/QueryStream](document-query-authorization.md)
use these reads with the selection, scoring and disclosure checks. The new
request fields are trusted planner context, not credentials for direct-node
access. Source retrieval, remote delegated authorization and RAG remain separate
requirements. The original three foundation objectives remain unfinished.

The protocol adds nine fields and one enum under `ai.protomolt.search.v1`.
Existing declarations are unchanged. New coordinators require matching node
responses; old requests with no projection remain supported by new nodes.
Stored index, WAL and source formats are unchanged.

## Evidence

`tests/lineage_reads.rs` covers projection, document views, duplicate and missing
candidates, malformed claims, empty and vector-only shards, compaction/reopen on
heap and segmented layouts, and a wire peer with malformed metadata, extra keys,
unrequested rows or duplicate ownership. Coordinator tests check independent
field actions before I/O, mandatory predicates on ungranted columns and stale
admitted versions. `tests/stats_incarnation.rs` replaces the node at lineage
resolution during a real public collapsed query.

Local validation: 463 library tests, 635 integration tests across 111 targets,
and 12 embedded tests passed (1,110 total); one existing live-sidecar conformance
test remains ignored. All five Android/iOS Rust target checks, tests/examples
compilation, formatting and vendored-proto checks passed. Descriptor comparison
against `ea0484b` confirms exactly nine additive fields and one enum with existing
declarations unchanged. No fleet deployment, device-runtime validation or fleet
latency measurement was performed.

## Parent expansion

`ExpandParents` is the reverse read: given parent keys, it lists every
admitted row of each parent on one shard, for document mode, where a
selected document returns all of its chunks. A key is a lineage
`parent_id`, or `1 << 63 | doc_id` for a row without lineage, which is its
own parent. A tagged key on a row that has lineage names no document.

A row is admitted when it is live and passes the mandatory document view
and the request's `filter` and `geo_filters`, resolved by the same code as
the filter bitmaps, under one shard read lock checked against the claimed
version. Rows outside the document store (vector-only rows) are admitted
only when nothing restricts membership. Rows come from a
reverse lineage index, so the cost follows the rows returned: a heap store
(the tail, a frozen part, or a shard with no index path) keeps each
parent's rows as they arrive, and a sealed part builds a sorted parent
table from its lineage section on the first request that reaches it and
keeps it for the part's life. That first request pays the build: one
decode of the part's lineage section and a sort, about 76 ms for a
2,000,000-row part in a release build (roughly 38 ns per row), and about
12 bytes of memory per row with lineage from then on. A part written by a
seal or a compaction, and every part after a reopen, starts without a
table, so the first expansion to reach each one pays again; later requests
cost about the rows they list (0.4 ms for one 10-chunk document at
2,000,000 rows). `examples/expand_parents_walk.rs` reports the first
request apart from the rest.

Each parent reports its exact admitted count. Above the required
`max_rows_per_parent` it lists no rows, so a caller can refuse an oversized
document without receiving it. Empty and duplicate parent lists and a zero
cap are `INVALID_ARGUMENT`.

`CoordinatorServiceImpl::expand_parents` asks every shard the placement
mask keeps (all of them under a document view), checks the version and view
echo and the filter's known columns, and refuses a reply that names an
unrequested parent or lists one twice, lists rows that disagree with its
count, out of order or outside its slot range, or claims a row another
shard returned. The cap is applied to each parent's count summed over every
shard, so the same request is refused or served identically on any shard
layout; a refusal is `FAILED_PRECONDITION` naming the parent and
`max_chunks_per_document`.

A relay asks every child for every parent, each under its own part of the
claimed version, checks each reply as the coordinator does, and answers as one
shard: counts summed, rows joined in ascending order, known columns ORed, over
the children's contiguous slot range. A parent whose sum is above
`max_rows_per_parent` keeps its count and lists no rows, so the coordinator
refuses it as it would over the nodes. A child that fails, or whose reply is
malformed, fails the relay's answer and is named.

Inside a query the coordinator is pinned to the copy of each shard whose
version it admitted, so expansion reads the copy the selection read: a
primary that was down at admission is read through its replica. A shard
the request already goes on without is not asked. A shard that fails
expansion is left out under the request's lost-shard policy, at stage
`QUERY_STAGE_DOCUMENT_EXPANSION`: when the request accepts a partial answer
the loss is recorded and the expansion is not whole; otherwise the shard's
error fails the request.

`tests/expand_parents.rs` covers request order, self-parented rows, the
view, filters with known and unknown columns, deletes, the per-shard cap,
malformed requests, a stale version, vector-only rows (admitted only when
nothing restricts membership, and never once deleted), a shard that cannot
answer failing the whole call, a parent split across two shards, and
agreement with a `ResolveParents` oracle through seal, compaction and
reopen; `src/coordinator/expand_parents_tests.rs` covers every reply check,
`src/relay/expand_parents_tests.rs` a relay's merge, and
`tests/document_mode/relay.rs` the route and document mode over relays.
