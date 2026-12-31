# Query read versions

Public `SearchService.Query` captures physical shard versions before selection
and checks them again after all query phases. `QueryStream` uses the same
executor before publishing its final result. Each version contains a mutation
epoch and a random shard-lifetime incarnation, so a restarted node at the same
address cannot impersonate the earlier read even with identical rows and scores.

## Selection and value reads

The coordinator probes every product `NodeService` endpoint, then pins the
successful endpoint for every phase of that query. Configured replica fallback
or hedging can select a reachable copy during this admission probe; a query
whose replica answered for a failed primary is `QUERY_STATUS_WARN` with a
`REPLICA_FAILOVER` issue. A shard with no reachable copy is left out at
admission when the request accepts a partial answer and fails the query
otherwise ([query status](query-status.md)). Subsequent phases do not switch
copies: when the admitted copy is lost the query runs once more as a whole at
the shard's other copy ([status](query-status.md#a-search-that-starts-over)).
Without another copy it fails, or leaves that shard out of an answer that may be
partial. Candidate `FetchValues` requests carry the admitted versions, which the
node checks under the same read lock as visibility and values.

[Membership reads](membership-visibility.md) also validate their complete version
against the admitted read set before returning any row IDs to the planner.
Filter and vector membership now return versions as well as lexical membership.
[Browse and aggregation](scoped-folds.md) use this same read set, including every
percentile round. Standalone execution admits and validates its own read set.

After execution, fresh probes must match all admitted versions, unless every
read named the rows of its version ([below](#queries-under-writes)). A scoring
retry that obtains newer statistics cannot turn an earlier selection into a successful
mixed-generation result. Mutation, compaction or node replacement refuses the
whole query with `FailedPrecondition`. On covered shards, the unchanged read
intervals overlap between the two fan-outs. There is no historical image
retention or MVCC: the caller starts again when data changes.

## Queries under writes

A query does not start again. The admission probe also names the rows each
shard held (`TermStatsResponse.rows`), and every later call names them as
`as_of`: the statistics, the text search or the scan, both legs of a composite,
the rescore of a pool, boosts, aggregations with their percentile rounds, the
walk of a column order, a boolean tree, the words that begin with a prefix, the
parents of a collapse, the rows of whole documents, a reranker's texts, stored
values and identities. A shard then reads exactly
those rows: rows added since stay out, and rows deleted since stay in. Nothing
can have moved under such a query, so there is no closing probe, and a shard that goes away once it has answered
everything no longer fails it.

- A shard that the filter of the query rules out gives no row, so the query goes
  on without it when it is down, or silent for the
  [version check timeout](query-status.md#version-check-timeout). Its version is
  then the one of the counts remembered of it, or else the last one read, and the
  answer is the one it had there: what was written to it since, and only a query
  without words has seen, is in no score. The filter is what every row must pass:
  one in the `must` of the root, or beside the selection. The query needs the
  shard while its version, or the counts of a word it ranks by, are not
  remembered yet, for the words that begin with a prefix, under a mandatory view,
  and to say that a column it names exists on no shard.
  A shard that was away or silent when the query pinned its versions is asked
  nothing more, so it costs the query one version check timeout in all. Two things
  are still read from it, at the remembered version: the counts of new words, and
  whether it has a column that the query names and no other shard knows. The
  counts that were remembered at the pin serve the whole query, also when the
  shard tells another version meanwhile. If the
  shard has ended that one, by a restart or a compaction, the query is refused
  once: the version is then forgotten, and the next query waits for the shard.
- The shard keeps no copy of anything. A scan is cut at the last row of the
  version, with one bit per row while it runs, and rows deleted since come from
  the [history of deletes](statistics-lifetimes.md#the-rows-the-statistics-counted)
  that text search uses.
- The version ends as it does for text search, with a compaction for example.
  The query is then refused with `FailedPrecondition`.
- When documents arrive after their vectors, a filtered scan of a version from
  between the two is refused the same way: the filter would judge those rows by
  values they did not have yet. Unfiltered scans are not affected. A collapse, an
  expansion and a boolean tree read such a row as it was: its own parent, and in
  no filter. Its identity, and its parent in a scan that collapses, are told as
  they stand now.
- A prefix costs one lookup per word that begins with it, and while rows were
  added since, a second one for how many of those have the word.
- A query through a relay still takes the closing probe. A relay names no rows,
  because each child holds a version of its own. So does any query over a
  clustered vector provider.
- `Aggregate`, a `HybridSearch` with a boost, and a `HybridSearch` or
  `Bm25Search` for the words that begin with a prefix, pin the versions of their
  shards and read them the same way. Beside a relay they read the versions again
  at their end.
- The next page of a cursor still needs unchanged data.
- With `DENSE_EXECUTION_MODE_AUTO`, an installed execution policy and a filter,
  the planner first counts the rows the filter keeps. That count still checks
  the version as it stands, so a write before it refuses the query.

The adapter in `query.rs` is crate-private; public handlers own these checks.
Other public routes and internal node operations retain their existing protocol
guarantees. Versions describe the product shards' physical rows. Independently
hosted vector-provider images still depend on that provider's existing protocol;
these probes do not establish a new cross-provider snapshot guarantee.

## Searching before the versions are told

The admission probe costs a round trip to the farthest shard before the search can
begin. When every shard told the same version at the last two probes, a query begins
at once at that version, with every call naming its rows, and sends the probe beside
it.

- **The answer counts only when every shard, asked after the query arrived, is still
  there:** the same address, the same lifetime, the same epoch, and for a vector
  clause the same description of its vector backend. A document that was written
  before the query is therefore always found.
- **Otherwise that run is dropped.** Its calls end on the shards, nothing it noted
  about them counts, and the query runs at the versions the probe told, in what is
  left of its time. That happens once at most.
- **A shard that is down or silent, or a replica that answers for its primary,** counts
  as moved, and so does a shard that is still bringing back rows.
- **Under writes the coordinator holds back,** because a dropped run is work the shards
  could have done for other queries. Each run is paid for and paid back when it counts.
  64 queries earn one, and 16 can be saved up. So one write drops 16 runs at the most,
  and over time no more than one query in 64 searches for nothing.
- **A `QueryStream` shows no row** before the versions are confirmed.
- **Not for every query:** a page asked for with a cursor, a query with the beginning
  of a word, one beside a relay (which names no rows) and one over a clustered vector
  backend wait for the probe as before.

`turbovec_queries_ahead_total` counts these runs, and
`turbovec_queries_ahead_dropped_total` the dropped ones.

## Metadata-only probes

`TermStatsRequest.version_only = true` requires empty terms and fields. Nodes
return only their version, the row counts it stands for, canonical visibility
fingerprint and column-known flags, with `TermStatsResponse.version_only = true`,
and the words that begin with each of the `prefixes` the request names. Corpus counts and lengths
are zero and statistics shares are empty. Without `prefixes` the node does not walk rows, postings
or tombstones for this probe, and can report its version during a bulk build;
that does not make the unfinished build searchable.

Relays forward the mode, require matching child responses, and publish their
composite child-version token. A changed child lifetime therefore invalidates a
root query or cursor through nested relays. Probe responses cannot populate or
evict corpus statistics in the coordinator cache. Missing mode echoes, mixed
modes and statistics in a probe response refuse rather than masquerading as an
empty corpus. Matching node, relay and coordinator builds are required.

This adds two metadata fan-outs to each query. The admission probe follows the
shard timeout and the configured hedge delay. Pending admission probe tasks are
aborted when their owning query future is dropped. No fleet performance claim
has been measured for this change.

## Cursors and streams

Cursor envelope format 2 adds an authenticated digest of the ordered read
versions, separate from the existing query, authority and topology digest.
Static mismatches reject before shard I/O; data mismatches reject after the
admission probes and before selection. A mutation, compaction, restart or
replica change invalidates continuation even when the boundary row and score
look unchanged. The digest covers every shard, so it is bound only when every
shard was pinned: an answer with a shard left out mints no cursor. Clients echo opaque tokens. The `pqc1:` transport prefix remains;
format 1 envelopes require restarting from the first page.

Stream admission and final version probes run inside the request's
`query_timeout_ms`. A failed check produces no final revision and no
successful completion. Pending
collector progress is not drained after failure. Previously emitted revisions
remain provisional and must be discarded on failed completion. They are not a
snapshot or authorization certificate. The full query profile's total time
includes the probes.

## Authorization and identity boundary

Restricted `Query` and `QueryStream` remain unavailable. Enabling them still
requires mandatory document selection and field use/disclosure checks across
every query shape, intermediate read, response and provisional frame. Physical
version checks support that work but do not authorize any read on their own.
Direct node authentication and remote delegation are separate requirements.

These ephemeral versions and opaque cursor digests are not stable document keys,
conditional-write versions, idempotency records or durability receipts. Stored
index, WAL and source formats are unchanged.

## Evidence

`tests/stats_incarnation.rs` replaces nodes between selection and value fetch,
and during scoring retries on unary and streaming routes. It also exercises
replica admission, an initial probe stalled beyond the query timeout, cursor
refusal after same-content node replacement, and child replacement through one
and two relay levels. `tests/granted_dictionary.rs` checks cursor refusal after
compaction. Cursor unit tests cover ordered complete claims, rebinding refusal,
opaque digests, malformed envelopes and old-format refusal.

`tests/visibility_stats.rs` compares metadata probes with real statistics across
heap, persisted and segmented stores, deletes, flush, compaction and reopen, and
checks that bulk builds expose only versions. Relay unit tests reject legacy,
mixed and nonempty probe shares. A cache regression proves that even a probe
with a newer incarnation cannot replace or evict existing corpus statistics.

Validation: 458 library tests, 621 integration tests across 108 targets and
12 embedded tests passed (1,091 total). One existing live-sidecar conformance
test remains ignored. All five Android/iOS Rust target checks, tests/examples
compilation, formatting and vendored-proto checks passed. Descriptor comparison
against `5b09cdb` confirms exactly three additive fields and two messages, with
existing declarations unchanged. No fleet benchmark, deployment or device-runtime
test ran; stored index and WAL formats are unchanged.

The full integration pass initially found two compaction assertions expecting
the older boundary error. They now require the earlier data-version refusal,
and the affected group plus every remaining integration target passed.


[Candidate lineage reads](lineage-reads.md) now apply the mandatory document view
and the query's admitted physical versions. Parent and group keys have separate
field projections and use/disclosure checks. These checks also protect the [public document-query paths](document-query-authorization.md).
