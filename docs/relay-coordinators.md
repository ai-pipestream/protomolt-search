# Relay coordinators

A relay is a coordinator process that presents itself to its parent
coordinator as one shard. It serves the node-facing surface over its
children, which are ordinary shard nodes or further relays, so a root
that fans out to a few hundred targets can stand over thousands of shards
with a level in between. Nothing new is spoken between levels: the parent
calls `NodeService` routes on the relay exactly as it calls them on a
node, and the relay calls the same routes on its children through the
coordinator's fan-out.

This is the restricted, read-only relay the
[2026-09-05 review](scale-out-coordination-review-2026-09-05.md) cleared.
The [proposal](scale-out-coordination.md) records the choices behind it.

## Running one

```sh
protomolt-search --role=coordinator --relay \
  --nodes=http://leaf-a:50051,http://leaf-b:50051 \
  --coord-listen=0.0.0.0:50060
```

`--relay` (`PIPESTREAM_SEARCH_RELAY`, `relay = true` in the config file)
takes the coordinator role only and one unnamed collection: a relay is a
dedicated endpoint for one collection, never a multiplexer of several.
The coordinator listener serves `NodeService` instead of `SearchService`,
with the parent-facing UDP signal lane on the same port (signed with
`--udp-hmac-key`, unsigned on loopback only, as on a node). A shard map
(`--shard-map`) works as it does on any coordinator, placement codes
included.

The parent lists the relay as a shard. Under a placement tree the relay
serves one leaf, and the parent's map entry carries that leaf's code.

At startup the relay checks its children and refuses to serve when their
slot ranges are not contiguous (see `Health`).

## The routes it serves

`StreamSearch`. The relay opens one stream per child, forwards every
child batch upward untouched (the packed records keep their global ids,
original scores, and order, so boundary ties survive), and forwards the
parent's floor raises and cancellation to every child on the relay's own
signed UDP sessions plus the gRPC twin. Queues are bounded; a
`grpc-timeout` on the parent's request ends the attempt when it passes.
The relay's terminal summary is issued only after every child's: sums of
the children's counts, the union of their column-known flags (the root's
typo rule reads them), and the one scoring fingerprint every child
reported. A child error, a child stopping before completing, a missing
fingerprint, or fingerprints that differ fail the attempt with the child's
own error code. A parent's `Stop` that the relay reads before its last
child's summary yields `QUERY_STATUS_WARN`; nothing orders it against that
summary, so a relay that reads it later may still answer
`QUERY_STATUS_SUCCESS`, as a node may, and the parent discards what follows
its `Stop`. The relay keeps no heap and raises no floor of its own. It passes
the parent's `keep_rows` or `keep_parents` on to every child, so each leaf
shard leaves out the rows under its own best that many.

When the parent's Start sets `allow_partial_results`, a child that cannot
be reached, runs out of capacity or does not finish inside the relay's shard
timeout is left out instead: the relay goes on with the other children and
its summary reports `QUERY_STATUS_WARN`, a `coverage` that counts the leaf
shards below it, and one issue per child it went on without, with that
child's address. The batches the child had already sent stay with the
parent. Any other child error still fails the attempt.

The relay's shard timeout is its own, or less when the parent says how long
it waits: a parent's Start carries `caller_timeout_ms`, and the relay keeps
back an eighth of that, at most one second, and tells each child the time it
gives. The margin has only to cover handing up what the relay already holds,
its summary and the rows still queued, one hop up: a second is far more than
that on any network a fleet runs on, and takes little from a long wait on a
slow but healthy shard, while an eighth leaves a short wait most of its time.
A relay whose child is stuck so ends that child's wait while its parent still
listens, and hands up what its other children finished. That
matters most to a search that shares its cutoff, whose parent cannot keep a
child's rows without that child's summary. A relay below another ends its
wait earlier still.

When `identity_limits` is present, the relay also forwards the
[snapshot-bound identity exchange](dense-identity.md). Child readiness includes
captured ID ranges; these route only the parent's selected winners back to the
same child streams, including through nested relays. Each unused child receives
an empty selection. The relay preserves caller order, validates each terminal
certificate and bounds the combined identity response. Legacy requests retain
the candidate/summary protocol. A disconnect or deadline releases child readers
even while delivery to the parent is backpressured.

`TermStats`. The children's shares are summed with checked arithmetic. A
`u32` document frequency that would overflow refuses by name; that is the
statistics contract's ceiling, and a relay does not hide it. Field
capabilities must agree across children: `known`, `positions`, and
`sentences` are one boolean each on the wire, a phrase needs positions
everywhere and a typo check needs the field somewhere, and a mixture has
no faithful spelling in one, so the relay refuses it by name. The epoch
the relay reports is a token (below).

When `TermStats.visibility` is present, every child must echo the requested
[document visibility](document-visibility.md) fingerprint. A missing or
different echo refuses, including a response from an older node that ignored
the restriction. Visibility-column known flags are ORed across children; these
are separate from the homogeneous field capability flags above. Counts and term
frequencies describe the requested view, while the epoch still names the
children's physical data state.

`Health`. The children's reports merged into one: counts summed, the base
slot the lowest child's, dimension and provider identity required to
agree. The parent derives one contiguous id interval from a health
report, so the relay serves `Health` only when its children's slot ranges
are contiguous, and refuses by name, naming the gap or overlap, when they
are not. A relay has no WAL and no live revision; it reports zeros and
`wal_clocked = false` and never invents a watermark for a subtree.

The keyword leg. `Bm25Query`, `Bm25PhraseQuery`, `Bm25QueryStream`,
`Bm25Rescore`, and `ShardLegs` (the raw per-leg lists behind global-rank
and score-blend fusion) forward to every child with the root's global
statistics, field order, and score stages unchanged and the parent's
epoch claim translated into each child's (below). Candidate batches and
the children's cutoff raises go up untouched, monotone; the parent's
raises and its stop go down; the relay's completion certificate follows
the last child's, with the children's counts summed and one fingerprint
required of all. Each child's terminal response merges by value into the
one the parent reads as a shard's: the local top-k lists concatenated
(the parent's global merge picks from the union), facet counts summed by
value and range buckets by position after checking each returned field, key
and exact interval against the request. Range count overflow refuses. Typed
bounds remain intact through nested relays. Column-known flags are ORed so the
root's typo rule sees the subtree, segment counts added with a check. A
facet no child knows stays unknown rather than refused, because the root
decides over shards this relay does not see. Hits pass through whole,
explain and identity included; a rescore routes each candidate id to the
child whose slot range holds it and refuses an id in none.

Two request shapes are refused by name on these routes: `stats_fields`
(a column statistic folds floating-point partials in the root's shard
order, and a relay would change it) and `cardinality_fields` (an exact
cardinality is a union of values, not a sum). A phrase through a relay
whose children disagree on positions is refused when the root fetches
statistics, as any mixed capability is.

One ordering note. The flat unary fan-out orders equal scores by shard
index and then id; a relay's children share one shard index at the
parent, so equal scores across those children order by id, as a
monolith orders them. The streaming route and the fused routes order by
id and by competition rank in both shapes, and the exactness gate covers
them bit for bit.

`SearchShard`. The unary vector scan the cascade gates on and the plain
vector `Search` runs without `--stream-search`. The relay opens one
`SearchShard` stream per child (a child the placement mask rules out is
not asked), forwards the parent's floor raises to every child and each
child's raises to the parent (a child's k-th best is a lower bound on
the relay's, so the parent's running maximum only tightens), and, once
every child has sent its terminal message, answers one `Done`: the
children's local lists concatenated in score order (ties by id), the
scan counters summed with a check, the column-known flags merged through
each child's implied leaves. The relay keeps no heap and does not
truncate: the parent's merge picks the top-k from the union exactly as
it does over leaves, and with `tie_complete` the union holds every
child's boundary tie group, so the cascade's score-defined pool is the
same set it is over leaves. A child error, a child closing before
`Done`, the parent's deadline, or a map move fails the attempt by name.
As on `StreamSearch`, a parent that sets `allow_partial_results` gets the
other children's lists with a WARN status, the leaf coverage and one issue
per child left out. `BrowseShard` does the same, and so do the reads a request
begins with, `TermStats` and `GetVectorBackend`, so a child that is down when a
query starts is missing alone, and the keyword routes and `ShardLegs`
([query status](query-status.md#relays)).

Children left out. Once a scan or a first read of a query went on without a
child, every later request of that query names the child in `left_out`: the
Start of a search, `BrowseShard`, `GetVectorBackend`, `TermStats`, the keyword
routes, `ShardLegs`, `ResolveParents`, `ExpandParents`, `FetchValues` and the three rescore routes.
The relay asks no child named there and hands the list on, so a relay below
finds its own children in it. The unary routes keep one version: the request
carries the token the parent holds, the relay reads the named child's version
out of it, holds the other children to theirs, and answers with the same token
while none of them moved. A child lost to the first read has no version there
but a mark, and a request under such a token that does not name the child is
refused. A list without a token is taken by the first reads, the scans, the keyword
routes and `ShardLegs`, and
refused by every other route, since nothing would stand for the child. Ids are
then not routed by slot range, because a relay among the children cannot report
its range without the node it lost: each child asked is sent every id and drops
those of another shard. `ExpandParents` allows a gap between its children's
slots in that case, and still refuses an overlap. `GetVectorBackend` sums the
rows of the children asked and counts the leaf shards of all.

`VectorRescore` and `ExactVectorRescore`. Each candidate id is routed to
the child whose slot range holds it; an id in no child's range is
another shard's and is dropped, as a node drops an id outside its own
range (the boolean planner and the FP32 rerank send every shard every
candidate; the cascade routes by shard, and a relay is one shard to it).
`Bm25Rescore` follows the same rule, except that a parent that takes a partial
answer has every child sent every id: a child that is down tells no range. A child that the cascade's filter rules
out is asked only for its version, and is not missed when it is down. Hits merge in the order a node
answers in (score descending, then id; request order for the exact
route), and the exact route's byte and page counts are summed with a
check.

The bitmap routes. `ResolveFilterBitmap`, `ResolveLexicalBitmap`, and
`ResolveVectorBitmap` answer one packed bitmap over the relay's slot
range: each child's bitmap is laid at its slot offset (which its
`base_label` must equal), lengths and zero padding are checked, the
relay's `label_count` runs to the last labelled child, and the slots
between a child's last label and the next child's first are zero, as
they are on a node. The contiguity rule applies through the children's
health reports, so a gap or an overlap refuses by name before any bit is
placed. The filter route sends each child the tree with its implied
clauses removed and merges the flags back over the request's tree; the
lexical route's `stats_epoch` is a relay token (below), which a rescore
that echoes it translates. With these a filtered top-level query runs
through a relay unchanged.

`EvaluateBoolean`. The recursive boolean planner sends each shard the
planned tree and takes back that shard's best `depth` members
(`docs/query-api.md`, "Recursive boolean execution"). A relay forwards
the tree to every child with the parent's stats claim translated into
each child's, and answers the ranked union of the children's lists cut
to `depth` (score descending, then id, the root's own order), the match
and segment counts summed, and each leaf's known-column and score-stage
flags joined. The answer's `stats_epoch` is a relay token. A tree that
carries a root aggregate is refused by name: the fold's order is the
root's, and this level does not compute it.

The dictionaries. `ExpandTermPrefix` answers the union of the children's
terms in byte order and its exact size while every child is within the
cap; a child past the cap answers a count above it and no terms, and the
relay then does the same with the largest such count, which is a lower
bound on the subtree's and enough for the root's refusal. The words asked for
with a version (`TermStatsRequest.prefixes`) are merged the same way. `SuggestTerms`
unions the entries with each term's df summed (checked) and the
tombstone counts added; a child past the scan bound is treated the same
way. A field no child knows stays unknown for the root's typo rule.

Diagnostics. The relay serves `DiagnosticsService` on the port the root
already talks to, because the root asks each shard's address for its
layout (`docs/diagnostics.md`). Its `GetShardDiagnostics` answers one
layout, the children's merged: rows, live rows, tombstones, and tail
rows summed, the children's segments concatenated with the child index
in front of each segment id, `segment_pruning` and `floor_sharing` true
only when every child has them, one placement code when the children
agree and `placement_mixed` when they do not, and a child whose
diagnostics are unserved named in `layout`, which starts with `relay
over N children`. Knobs, metrics, and the recent-request ring are the
relay process's own.

The check of a clustered vector backend's record (`CheckBackendRows`). The
whole record goes to every child, each finds its own shard in it, and the
answer has the children's interval, with their deleted rows summed. One
child whose rows the record no longer has refuses the call for the relay's
whole interval ([why](clustered-turbovec.md#a-backend-that-is-out-of-date)).

The fetches by id (`GetDocuments`, `ResolveParents`, `FetchValues`). Each
id goes to the child whose slot range holds it (the ranges come from the
children's health reports, as the rescore routes read them), and the
answers come back in the caller's order: an id the caller repeats is
answered once per occurrence, and an id in no child's range is left out,
which is what a node does with an id outside its own range.
`ResolveParents` and `FetchValues` ask every child not left out, an empty
id list included, because the known flags the root's typo rule runs on come from
every shard and the read receipt needs each one's version;
`GetDocuments` carries no receipt and asks only the children with ids.
`RescoreMatryoshka` routes its ids the same way and carries no receipt;
the children hold disjoint rows, so their tier scores merge into one list
in the order a node gives (best first, ties by ascending id) and are the
scores the children computed, bit for bit.
`FetchValues` ORs the stage and projection-leaf known flags and merges the
projection types (children that know a column must agree on its type);
`ResolveParents` requires each child to echo the request's lineage field
selection. The receipt on each is a relay token over the children's
versions, the relay's incarnation, and the fingerprint of the visibility
the caller sent, which every child must echo (a child echoing another
scope refuses by name); the parent's claim on the next call translates
back into each child's claim.

`ExpandParents`. Every child is asked for every parent, since a document's
chunks can lie on any of them, and the relay sums each parent's count and
joins its rows ([parent expansion](lineage-reads.md#parent-expansion)). A
parent whose sum is above the caller's cap keeps the count and lists no rows,
as on a node. The children's slot ranges must be contiguous, and the receipt
is a relay token as above.

`BrowseShard`. Every child pages from the same boundary (a row's keys and
id, which each child applies to its own rows), and the relay merges the
pages in the request's sort order, then id (id order alone when unsorted,
the order the root sorts a node's page in), cut to `k`, re-emitting each
row's keys as its child sent them. Known flags OR; the sort column types
must agree where known; segment counts add with a check. A cursor the
root mints binds the read versions it saw, which under a relay root are
relay tokens, so a cursor pages with the root that minted it.

The folds (`AggregateShard`, `QuantileCounts`, and `BooleanQuery.aggregate`
inside `EvaluateBoolean`). Every child folds the request as sent (an id
list names rows a child may not serve, which it leaves out), and the relay
folds the children's answers in child order through the root's own fold
(`AggMerge`, `PctMerge`), then answers as one shard's partial: the exact
int and unsigned sums as their words, the compensated double sum as its
pair, the moments as Chan's merged state, extrema, the distinct sets as
sorted lists; groups join by value, histograms sum by bucket, quantile
counts add with a check. The caps a root applies (`max_groups`,
`max_buckets`, `max_distinct`) apply at the relay, so it refuses where the
root would. A Boolean quantile round translates the plan's claim per child
as `EvaluateBoolean` does, and a Boolean aggregate's fold carries a
receipt of its own, which the root checks as it checks a shard's.
Exactness: a relay over a prefix of the root's shard order (one relay over
all of its children, or relays nested in a chain) folds bit for bit as the
root folds the shards, because folding a partial into an empty state
copies it and the compensated sum of a state's pair is the state's sum.
Relays side by side fold their doubles compensated at each level, which
can differ from the flat fold in the last bit for a double sum, mean, or
variance; counts, int and unsigned folds, extrema, histograms, percentile
partials, and quantile counts are exact in any grouping, and so is a
double sum whose values sum exactly.

Every other `NodeService` route refuses UNIMPLEMENTED naming the route
and the relay: no ingest, no administration, no snapshots, and no
per-shard fusion (`HybridShard`: the two-level fusion mode fuses one list
per shard at the root and is partition dependent by design, so a relay
standing as one shard would change the answer; the fused routes compose).

`GetVectorBackend`. The root's dense preflight asks each shard for its
provider identity before a public query scores anything, so the relay
answers with the descriptor and configuration its children share and
their vector counts and leaf shards summed. A child without a backend, one
that reports no leaf shard, or one whose descriptor or configuration
differs from child 0's, refuses by name: a relay presents one provider
identity, never a mixture behind one answer. The relay keeps each child's
leaf count, and its parent keeps the sum: a coordinator counts a shard that
sends no coverage of its own, such as one it loses as a whole, as the
leaves behind it ([query status](query-status.md#relays)).

## The epoch token

A node's `TermStats` response carries a mutation epoch and a 32-byte opaque
`stats_incarnation`. Scoring echoes both as `expected_stats_epoch` and
`expected_stats_incarnation`. Either mismatch refuses with the `stale stats
epoch` prefix. The identity changes on a new shard lifetime, including restart
or replacement at the same network address; the mutation count alone is not
sufficient.

A relay reports a token bound to the tuple (collection, map revision, children
in shard order, each child's incarnation and epoch), plus its own independent
32-byte incarnation. The same tuple gets the same token. The relay verifies its
own incarnation, translates the token into a complete claim per child, and the
children enforce those claims. This composes through multiple relay levels.
The parent invalidates, refetches and retries once with a new complete claim;
a second concurrent change refuses. No retry drops its fence.

The legacy numeric token allocation retains its 32-bit clock prefix and counter,
but restart isolation relies on the separate OS-random 32-byte identity, not
the clock. The registry retains the newest 256 tokens. Counter exhaustion
refuses allocation rather than wrapping. Unknown tokens and tokens issued under
an older map revision refuse. Zero with an empty incarnation means no claim;
a nonzero epoch without its incarnation refuses. New coordinators require a
complete version in every statistics response, including empty shard shares.
Upgrade the coordinator and its entire node/relay tree together.

## Map interface

The relay never reads its shard map from a file or from the
coordinator's authority directly. It consumes a `MapSource`
(`src/relay.rs`):

```rust
pub trait MapSource: Send + Sync {
    fn current(&self) -> MapSnapshot;          // one reading, stamped
    fn changes(&self) -> watch::Receiver<u64>; // wakes on a new revision
}
pub struct MapSnapshot {
    pub control_revision: u64,
    pub topology_generation: u64,
    pub map: Arc<RelayMap>,                    // routes with codes, placement tree
}
```

Every decision pins the snapshot it was made under and refuses by name
when that revision is no longer the current one: a stream that is still
waiting on children when the map moves is cancelled and fails with the
two revisions named; a `TermStats` or `Health` answer computed under an
older map is not served; a token carries the revision it was issued under
and refuses afterwards. A parent retries under the current map.

Today the only source is `CoordinatorMapSource`: the coordinator's
file-polled shard map, with the topology generation as the control
revision and the coordinator's publication watch as the change
notification. Each reading is one frozen snapshot of one publication. A
replicated control state implements the same two methods behind the
relay without touching relay code.

## What is not composed yet

What a general relay still needs beyond this scope, and why each waits:
per-shard fusion (`HybridShard` serves the partition-dependent two-level
fusion mode and cannot be regrouped without changing the answer; the
fused routes are the composed path), the `stats_fields` /
`cardinality_fields` shapes on the keyword routes (a column statistic
folds in the root's shard order and a union of values is not a sum of
counts; the fold-state approach of `AggregateShard` would serve them and
has not been applied), bitmap routes over children whose slot ranges are
not contiguous (the contiguity rule stands), recursive ingest, a
wider statistics contract past `u32`, and leaving out a child the parent
did not name on the bitmap routes and health. Each is a separate gate with its own equivalence test.

Reference: `tests/relay.rs` (flat, one-level, and two-level execution
bit for bit, ties across relays, an initial floor, the token and the
child's enforcement, a map move, a child error, a parent's stop, the
refusals, the contiguity rule; for the keyword leg: lexical queries on
the unary and streaming routes with explain and facets, global-rank and
score-blend hybrids, the stale-epoch refusal end to end and the refetch
that restores it, a phrase under mixed positions, a stop mid-stream, and
a rescore routed by id; for the vector side: the unary scan with and
without `tie_complete` and collapsed by parent, the cascade and
decomposed fusion, filtered and recursive boolean queries with lexical,
dense, and FP32-reranked clauses (the boolean tree evaluated on the
children and merged), the bitmaps laid over the children and the gap
refusal, the dictionaries as the union of the children, and the
diagnostics through the root; and for the fetches and folds: documents,
lineage, and values by id through one and two levels equal to the
children's answers in the caller's order with a repeated and a foreign
id, the receipt's token translating back and a foreign incarnation
refused, browse pages sorted and unsorted with a cursor through relay
roots equal to the flat root, the aggregate with count, exact sums,
extrema, cardinality, a group-by, a histogram, and exact percentiles
through one level, permuted, and two levels equal to the flat root, the
moments equal through a relay over all children and through a chain, and
the Boolean aggregate through relays equal to the direct root). The
receipt's refusals (a child off the scope, off the claim, or missing) are
unit tests in `src/relay.rs`.
