# Statistics lifetimes and fenced retries

A process-local mutation count cannot identify a shard. The regression in
`tests/stats_cache.rs` constructs two node lifetimes with equal mutation counts
and different document frequencies. Before this change the replacement accepted
the first node's cached statistics and returned a score under the wrong corpus.

`TermStatsResponse` and lexical `MembershipBitmapResponse` now carry a 32-byte
opaque `stats_incarnation`, alongside `stats_epoch`. Each in-memory shard
lifetime generates this identity once using OS randomness. It is retained for
reads and mutations in that lifetime, not persisted into an index or reused
on reopen. Compaction swaps the in-memory shard state and therefore also
changes this identity. Entropy failures refuse statistics publication; clocks
and counters are not fallback identities. Mutation-counter exhaustion rotates
the incarnation and restarts at epoch one instead of wrapping a version.

`Bm25Query`, its streaming form, `Bm25Rescore`, `ShardLegs`, and `HybridShard`
echo both fields, with `expected_stats_incarnation` naming the identity. The
node checks the complete claim under the same guard that reads postings.
The phrase route embeds a BM25 request and uses the same guarded fused scorer.
Nonzero claims without exactly 32 identity bytes refuse. Zero and an empty
identity retain the explicit no-claim protocol for direct callers supplying
statistics themselves; the coordinator's statistics consumers never use that
escape on retry. A valid identity paired with epoch zero also refuses.

The cache requires complete versions even for empty shares. Its per-node entries
retain both fields, and a version change evicts every document visibility scope.

## The rows the statistics counted

A claim refuses once anything is written, so a shard under steady writes would
refuse searches that did nothing wrong. A node's `TermStatsResponse` therefore
also names the rows it counted (`rows`: the lifetime, the count of changes that
removed rows, and the numbers of document and vector rows). The coordinator sends them back
as `Bm25QueryRequest.as_of` when it has just read the statistics. The shard then
scores exactly those rows: rows added since stay out, and rows deleted or
replaced since stay in. The scores are the ones it would have given before the
writes.

- Nothing is held for a search. The shard remembers which rows were retired by
  which change, in at most 4 MiB: 262,144 single deletes, or one bulk
  delete over 33 million rows.
- The version ends when rows are numbered anew (a compaction, a load, a snapshot
  install, a restart) or when more rows were deleted since than the shard
  remembers. The call is then refused as a stale claim is, and retried once.
- Cached statistics never carry it, since their rows may be long out of date.
  They still go out under the claim alone, and a refusal reads them again.
- `Bm25Query`, its streaming form and the phrase route read `as_of`, and so do
  the vector calls: `SearchShard`, `StreamSearch`, `VectorRescore`,
  `ExactVectorRescore` and `FetchValues`, and the hybrid ones: `ShardLegs`,
  `HybridShard` and `Bm25Rescore`. So do `TermStats`, `AggregateShard`,
  `QuantileCounts` and `BrowseShard`. A `HybridSearch` reads both of its legs, and
  scores its pool, at the rows its statistics counted, in every fusion mode.
  [Query read versions](query-read-versions.md#queries-under-writes) says
  which queries read as of their versions.
- A `Query` pins the versions of its shards first, and its statistics are then
  those of the pinned rows: `TermStatsRequest.as_of` counts the documents,
  lengths and terms of that version. Cached statistics serve it only when they
  are of the very version it pinned, and what it reads of an earlier version
  does not replace newer statistics in the cache.
- A relay sends no `rows`, because each child holds a version of its own, and
  refuses a request that names one. Searches through it use the claim.

Lexical membership planning carries the same pair into candidate rescoring.
A stale response triggers one fresh fetch and a retry with the newly fetched
version. Another change to those rows' version refuses; continuous
writes cannot cause the coordinator to turn off fencing. Missing identities from older statistics servers refuse
before use or caching. Upgrade a coordinator and all its nodes and relays as
one protocol cohort. No index, WAL, or protobuf source format changes are needed.

Relays issue their own lifetime identity and retain complete child versions
behind the numeric token. A child restart with the same mutation count changes
the tuple. An old parent claim is translated to the old child lifetime and
refused; a refetch obtains a new token. Relay token counter exhaustion refuses
rather than reusing a prior token. The existing numeric clock prefix is not
used as proof of lifetime identity.

These are statistics fencing identities. They do not provide a cross-shard
snapshot, durable document identity, an authorization credential, or cursor
stability across compaction. Document/field grants and the remaining durable
write contract are separate unfinished parts of the foundations work.

Evidence is in `tests/stats_incarnation.rs`, `tests/stats_cache.rs`, the relay
and visibility integration tests, and unit tests in `stats_identity`,
`stats_cache`, `node` and `relay`. `tests/bm25_as_of.rs` compares a shard's
answers before and after adds, deletes, a replacement and a flush, and writes to
a shard before every scoring call of a coordinator. The same-address replacement fixture retains
one TCP listener and pooled connection while replacing the complete node
handler. It compares a warm coordinator with a fresh one directly and through
one and two relay levels, and injects replacements at both scoring attempts to
prove that retries remain bounded and fenced.
