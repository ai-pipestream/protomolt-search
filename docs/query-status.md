# Query status, coverage and issues

Every search and query response states how complete it is. A reader never
infers completeness from an empty error field, from the number of rows, or
from the end of a stream.

`SearchResponse`, `Bm25SearchResponse`, `HybridSearchResponse` and
`QueryResponse` carry the same four fields, defined in
`proto/ai/protomolt/search/v1/query_status.proto`. `QueryStreamCompletion`
carries `status` and `issues` itself, and the `QueryResponse` nested in it
carries all four:

| Field | Meaning |
| --- | --- |
| `status` | `QUERY_STATUS_SUCCESS`, `QUERY_STATUS_WARN` or `QUERY_STATUS_FAILED`. |
| `coverage` | How many shards were planned, answered in full, answered in part, or are missing, and whether a safety timeout ended any part of the query. |
| `issues` | One entry per cause of a status other than SUCCESS: a reason, the stage, and the shard when the cause is one shard. |
| `shard_stats` | One entry per shard and stage, only when the request set `include_shard_stats`. |

## The three statuses

- **SUCCESS.** Every planned shard and every stage answered in full. A shard
  the request's filter ruled out before the search is not planned.
- **WARN.** The rows are valid and correctly ranked among themselves, but
  the answer is not the whole one: a shard is missing or its scan did not
  finish, a replica answered because its primary failed, or the reranker did
  not run for some or all rows. `issues` names each cause.
- **FAILED.** There is no usable answer. A unary RPC reports a failed query as
  a gRPC error, so as the status of a query this value appears only on the
  terminal message of `QueryStream`, next to the error code and message and
  one issue that gives the reason. An entry of `shard_stats` uses it too, for
  a shard the answer has no rows from.

A shard reports SUCCESS for its own scan only when every sealed segment and
the live tail ran to their own end. A walk that was stopped, cancelled or
ended by a timeout is never SUCCESS, whatever it had found.

## Reasons

| Reason | An answer may stand without it | Raised when |
| --- | --- | --- |
| `SHARD_TIMEOUT` | yes | A shard did not finish inside the shard timeout. |
| `SHARD_UNAVAILABLE` | yes | A shard could not be reached, refused the call as unavailable, or the call broke on its way: a reset stream or a connection that closed, as when a node dies in the middle of a call. |
| `RESOURCE_EXHAUSTED` | yes | A shard refused the call for lack of capacity. |
| `REPLICA_FAILOVER` | yes | A shard's primary failed and its replica answered. The rows are complete. |
| `STAGE_TIMEOUT` | yes | The reranker did not answer in time. The order of the stage before it stands. |
| `STAGE_UNAVAILABLE` | yes | The reranker could not be reached. The order of the stage before it stands. |
| `MISSING_CANDIDATE` | yes | The reranker had no text for some shortlisted rows and left them as the stage before it ranked them. |
| `CANCELLED` | no | The caller went away. |
| `INVALID_REQUEST` | no | A shard or stage refused the request itself, for example a filter that does not compile. |
| `UNAUTHORIZED` | no | A shard or stage refused the caller. |
| `INTEGRITY_ERROR` | no | Any other error: a scoring fingerprint that differs between shards, a moved read version, data loss, an internal error. |

The last four reasons never produce WARN. A query that meets one of them
fails as a whole, whatever the request accepts, unless the error is one a
replica may answer for and the replica does (below). So does a query none of
whose planned shards answered: there is nothing to return.

Every shard error keeps its own gRPC code when it fails the query, so a
caller sees `UNAVAILABLE`, `DEADLINE_EXCEEDED` or `PERMISSION_DENIED` as the
shard gave it. A call that broke in transit carries no code of the shard's:
the coordinator tells it from a status the shard sent by the transport error
behind it, and counts it as `UNAVAILABLE`. When such a call fails a query,
`Search`, `Bm25Search`, `HybridSearch`, `Query` and `QueryStream` report
`UNAVAILABLE`, and a relay passes a child's broken call up as `UNAVAILABLE`:
the transport error does not travel with a status. A query none of whose
shards answered fails with `DEADLINE_EXCEEDED` when each of them timed out,
with `RESOURCE_EXHAUSTED` when each of them refused for lack of capacity, and
with `UNAVAILABLE` otherwise. A route that holds the request to every shard
from its first step fails by the same rule for the shard it lacks. Any other
call to a shard the request already went on without is refused with
`UNAVAILABLE`.

Three transport cases read differently from what one might expect. A
`grpc-timeout` that runs out on the calling side is `CANCELLED` with a
transport error behind it, so it counts as unavailable and not as a timeout.
A proxy that ends a response with `RST_STREAM(NO_ERROR)` gives `UNKNOWN`
with no transport error, which reads as `INTEGRITY_ERROR`. A connection
refused for `INADEQUATE_SECURITY` gives `PERMISSION_DENIED`, which reads as
a refusal.

A replica answers for its primary unless the primary refused the request:
an `INVALID_REQUEST` or `UNAUTHORIZED` reason, or `FAILED_PRECONDITION`.
Such a refusal fails the query without the replica being asked, so a refusal
of the caller or of the request never becomes a WARN. Every other failure is
that copy's own: it is away, slow, out of capacity, broke off in the middle
of the call, or reports a fault such as `ABORTED`, `INTERNAL` or
`DATA_LOSS`. The replica holds the same rows and is asked while the shard
timeout the two copies share lasts. Its answer is whole and carries
`REPLICA_FAILOVER` with the primary's error. A shard both of whose copies
failed is reported with the error that must fail the query when one of them
gave one; otherwise as timed out when either copy timed out, as out of
capacity when both were, and as unavailable in every other case.

A replica is asked in two places only. The unary vector fan-out asks it in
the search call itself: a plain `Search` on a coordinator without
`stream_search`, and the vector leg of a cascade. Every route that pins its
read versions first, which is every `Query` and every vector or hybrid
search under a document grant, field permissions or a named vector field,
asks it in that first read and then stays with the copy that answered: the
versions it holds are that copy's. A pinned copy that fails later in the
request is a lost shard. The backend read that opens a plain `Search`
follows the same rule and records no failover.

No other call asks a replica: not the streamed vector fan-out, not a plain
`Bm25Search`, not a statistics, scoring, rescore or boost call. A
`HybridSearch` without a grant runs the cascade unless it names another
fusion. Its vector leg fails over, its statistics and rescore calls then go
to the primary that is down, and the query fails. A boost on a
`HybridSearch` under a grant runs outside the pinned read and asks the
primary too.

`FAILED_PRECONDITION` counts as a refusal although two of its uses are
states of the copy: "shard has no index yet" and "shard index disappeared
mid-setup". A primary in one of them fails the query with its replica
unasked.

A replica that answers first in a hedge race is not a failover, whether its
primary was slow or would never have answered: no error of the primary had
arrived, so the answer is SUCCESS and carries no issue.

## Accepting a partial answer

`allow_partial_results` on the request decides what a missing shard or a
reranker that did not run does to the query:

- absent: the coordinator's configured default applies. The serving binary
  defaults to true (`--allow-partial-results`, `allow_partial_results` in the
  configuration file). A coordinator built as a library with
  `CoordinatorServiceImpl::new` refuses a partial answer until
  `with_allow_partial_results(true)`. The embedded engine defaults to true
  (`EmbeddedSearchConfig.allow_partial_results`).
- `true`: the rows of the shards that did answer come back with WARN.
- `false`: the query fails with the error of the shard or stage.

Two reasons give WARN even to a request that refuses a partial answer,
because every row is still in the answer: `REPLICA_FAILOVER` and
`MISSING_CANDIDATE`.

A request that carries a cursor always refuses a partial answer, whatever it
asks.

An answer that went on without a shard never claims `parents_colocated`: the
shard it lacks proved nothing about its parents.

## Cursors

`next_cursor` is minted only on a SUCCESS answer, and a resumed page that is
not SUCCESS is refused with `FAILED_PRECONDITION` ("a cursor continues only a
complete answer, and this page is not one; restart from the first page"). A
page drawn from part of the fleet has no well-defined next page.

This includes `REPLICA_FAILOVER`: while a shard's primary is down and its
replica answers, queries return complete rows under WARN and paging is not
available. Paging resumes once the primary answers again.

## Safety timeouts

Two timeouts bound a query. They are the only clocks that end a shard's
work; nothing else stops a walk early except cancellation by the caller.

| Setting | Flag and configuration key | Per request | Default |
| --- | --- | --- | --- |
| Shard timeout | `--shard-timeout-ms`, `shard_timeout_ms` | `shard_timeout_ms` | 120000 |
| Query timeout | `--query-timeout-ms`, `query_timeout_ms` | `query_timeout_ms` | 120000 |

Each takes 1 to 3600000 ms; a value outside that range is refused by name.

- The shard timeout bounds each wait on one shard, primary and replica
  together. A shard it ends is `SHARD_TIMEOUT`, and a primary that runs it
  out is not followed by its replica.
- A vector scan that reads under admission waits twice, each time within
  the shard timeout: for every shard's read receipt, and then for each
  shard's rows. That is every vector scan for a caller under a document
  grant or field permissions, and every one that names a vector field.
- The query timeout bounds the whole request. A caller's shorter gRPC
  deadline replaces it. On `QueryStream` it runs from acceptance of the
  stream through the terminal message.
- The fan-outs stop a little before the request's budget ends, so the
  response can still be assembled: a tenth of the budget, at most 500 ms.

A shard that hangs therefore costs the smaller of the shard timeout and what
is left of the fan-out's share of the budget. With both timeouts at their
defaults a hung shard uses that whole share, whichever step it hangs in.
`Query` reads every shard's versions before it searches, so a shard that
answers nothing is left out at that step, 119.5 s into the request, and
everything else the query does comes after.

A step that starts with less than the reserve left of the fan-out's share
waits half of what the request still has: 250 ms at first under the
defaults, then half of the rest each time. Every later step is left some
time that way, and none waits to the request's own deadline. A shard that
does not answer a late search step in time is lost like any other, so the
answer is WARN with fewer shards.

Not every late step may lose a shard. Every route that pinned its read
versions ends by reading the version of each shard it still has once more,
and that closing read fails the query on any shard's error, a timeout in
its halved window included. The fetch of identities and stored values, a
boost and a signal stage fail the query on any shard error as well. So does
a route that needs every shard, a query with no shard left, and an answer
whose assembly runs past the request's own deadline. An operator who wants
a query to outlive a hung shard with time to spare sets the shard timeout
well below the query timeout.

These are safety nets against a shard that never answers. They are not a way
to buy latency: a timed-out shard is always reported, never presented as a
complete answer.

Neither the flag parser nor the configuration file refuses a name it does
not know. A deployment that sets `--shard-deadline-ms`,
`--stream-finish-settle-us`, `--stream-finish-deadline-us` or
`--stream-poll-delay-us`, or a configuration key of those names, starts with
the timeouts above and nothing says the setting was ignored.

## Rows kept from a shard that timed out

On the streaming vector route a shard sends rows as it finds them, and the
coordinator raises the shared floor from rows it has already received. When
such a shard then times out or fails, the rows it had sent stay in the
answer: floors derived from them have already pruned the other shards, so
dropping them would leave a hole no other shard can fill. The shard counts as
`shards_partial`, and its issue's `rows_retained` says how many of its rows
the response keeps.

Each batch of a plain row stream carries the document identity of its rows,
read under the snapshot the stream opened on, so a kept row can be presented
without asking its shard again. A stream that collapses rows into parents
sends none. A later stage that would need the lost shard for a
kept row, a stored value or an FP32 rescore, cannot be served for that row.
The query then fails with `UNAVAILABLE` and names the row and the stage.

## A shard lost on the unary vector route

On the unary vector route a shard returns its rows only when its scan ends,
and the shards prune against one shared floor meanwhile. A shard that is left
out after its floor raised the shared one may have had the others prune rows
that only its own rows outranked. The coordinator records the highest value
each shard raised the floor to. When the shards that answered hold `k` rows
that score above the lost shard's value, none of the rows they dropped under
it could be among the best `k`, and the pass stands. Otherwise the pass is
dropped, and the shards that are left are asked again without the lost one,
inside the time the request has left. Two kinds of pass are asked again
whenever a lost shard raised the floor: a search that collapses rows into
parents, which keeps groups and not rows, and a pass in which a shard
reports a graph walk that ended at the floor or on patience. Such a walk
may have skipped candidates under the floor and never reached rows above it,
and a walk that skipped under the floor and then ran out of patience
reports only the patience. Patience is on under the built-in FAST preset and
off under BALANCED, so under FAST a pass that loses a shard whose floor
counted is asked again as a rule.
A shard left out before any floor of its counted costs the pass nothing.
When no shard is left to ask, the query fails as its shards did.

The rule looks at the shards a pass lost. It does not see a floor raised
through one copy of a shard when the other copy gives the answer: a relay
shard with a replica relay, where the primary relay raised the floor from a
child's rows and the replica relay then answers without its own copy of
that child, first in a hedge race or after the primary relay failed its
scan. The answer is WARN for the missing child, and rows the other shards
pruned under that floor are not asked for again.

A relay cannot run its own part again, because its parent has already pruned
against the floors it sent up. A relay that loses a child whose floor was
above every floor the relay had seen, its parent's included, fails its scan
with the code of the child's failure. A parent that has no replica for that
relay goes on without the whole relay and applies the rule above to its own
pass. One hung leaf under a relay can therefore cost the answer every leaf
of that relay, and a second pass over the rest.

## Lexical and hybrid queries

- **BM25.** Scoring uses fleet-wide statistics gathered in a first round. A
  shard that fails in the scoring round is left out, and the statistics of
  the first round stay in force: the remaining rows score exactly as they
  would have in the complete answer. On the streamed BM25 route a pass that
  loses a shard is dropped and run again without it. One case reads the
  statistics again: a shard that refuses the scoring round because its
  statistics moved has the round run once more with fresh statistics, and
  those come from the shards the request still has.
- **Hybrid.** One call per shard serves the vector leg and the BM25 leg
  together. A shard that fails it is missing from both legs, under
  `QUERY_STAGE_HYBRID`, so the fusion never sees one leg of a shard without
  the other. The clustered vector backend answers the vector leg for every
  shard before any shard is asked, and the coordinator places its labels
  on shards from what each shard says of itself in a health read that
  waits the shard timeout. The vector rows of a shard that then fails the
  hybrid call are dropped with its BM25 rows. A shard that is down, that
  is silent in that read, or that is already lost when the statistics are
  read a second time fails the query: its labels cannot be placed.
- **Boosts and signals.** A boost or a signal stage scores rows that are
  already merged into the answer. A shard the request went on without
  before that holds none of those rows and is not asked: the stage scores
  the rows of the shards the request still has, under their statistics. A
  row the answer kept from a shard that stopped answering cannot be scored,
  and fails the query. From the stage's first call on, a shard that fails
  fails the query with its own error: the answer could not be presented
  without a shard whose rows it holds.
- **Reranking.** The shortlist is reordered only once the reranker has
  answered. A reranker that times out or cannot be reached leaves every
  score and position of the stage before it as it was, and so does a text
  fetch that needs a shard the request went on without. A shortlisted row
  without text is never sent to the reranker. It keeps its score from the
  stage before and is placed after the reranked rows, in its earlier order,
  under `MISSING_CANDIDATE`. An answer that does not score each row it was
  sent exactly once fails the query as an integrity error. A query that
  runs its selection again at a greater depth forgets what the reranker of
  the dropped run reported.

## Dense execution receipts

A dense query's receipt says how far its scan went, and it is built from the
shards that answered in full. An answer that goes on without a shard never
certifies exhaustive coverage: its receipt reports
`DENSE_COVERAGE_CANDIDATE_SET` even when every shard that answered was
enumerated. A complete answer under `REPLICA_FAILOVER` keeps the coverage
its shards certify.

The dense policy optimizer measures whole answers only. It asks for each
measured query with `allow_partial_results` off, and a measured query that a
replica answered for its primary ends the sweep with `ABORTED`, so no point
is fitted to a fleet that changed under it.

## Routes that need every shard

A missing shard fails these routes whatever the request accepts, because
their answers are counts or exact sets that part of the fleet cannot give:
decomposed hybrid, cascade, the boolean fan-out, browse, aggregations and
percentiles, suggest, rescore, candidate fetch for reranking, lineage reads,
membership reads, the clustered vector backend, and variants.

Browse, the boolean fan-out, decomposed hybrid and cascade hold the whole
request to this from their first step. A shard that fails any call of
theirs, the statistics round included, fails the query with its own error.
A request that already went on without a shard, one that was unreachable
when the query pinned its read versions, fails with that shard's error under
`UNAVAILABLE`, `DEADLINE_EXCEEDED` for a shard that timed out, or
`RESOURCE_EXHAUSTED` for one that was out of capacity.

An answer of browse, the boolean fan-out or decomposed hybrid counts every
shard it asked as complete, since it stands only when each of them answered.
The clustered vector backend is one index over the whole fleet, so its
answer counts every shard the request's filter did not rule out, and a
vector search on it fails for a request that already went on without a
shard: the index would answer with that shard's rows.

## What a restricted caller sees

`status`, the shard counts and `timed_out` of `coverage`, and the `reason`,
`stage` and `shard` of each issue are disclosed to every caller. An issue's
`target`, `detail` and `rows_retained`, and all of `shard_stats`, are
execution details: a caller under a document grant or field permissions
reads them as empty. See [query disclosure](query-disclosure.md).

A document grant names columns, and at least one shard of the answer has to
hold each of them. When the only shard that holds one is lost, a later step
that checks the columns over the shards that are left fails the query with
`FAILED_PRECONDITION`: a statistics round, a rescore, a value fetch or an
aggregation. A query with none of those steps returns WARN. A column that a
score stage or a lexical projection reads follows the same rule with
`INVALID_ARGUMENT`.

## Health

`ClusterHealth` grades each target and the fleet as `HEALTH_STATUS_OK`,
`HEALTH_STATUS_WARN` or `HEALTH_STATUS_CRITICAL`.

- A target the probe cannot reach is CRITICAL.
- A target is WARN when it answers the probe, but a query on this
  coordinator timed out on its shard, found it unavailable or was served by
  its replica. The issue stands until the shard's primary has answered both a
  health probe and a query cleanly since. `standing_issue` gives the reason.
  A query marks a shard it went on without, and a shard whose timeout or
  unavailability failed it in a vector fan-out, a BM25 round, the hybrid
  call, a statistics round, the backend read or a version read. A query that
  fails on a direct call of a route that needs every shard (a boolean
  evaluation, a value or lineage fetch, an aggregation, a rescore, browse, a
  membership read, a clustered read) leaves no mark.
- The fleet takes the worst status among its targets, except that a shard
  with one reachable and one unreachable target is WARN: its queries are
  still answered.

## Relays

A relay reports its own status, coverage and issues to its parent, and the
parent merges them: the coverage counts the leaf shards below the relay, and
each forwarded issue names the relay's shard index and the address of the
child that failed. The parent's `allow_partial_results` travels down with the
call.

A relay answers without a child only on `SearchShard` and `StreamSearch`.
Its metadata routes (vector backend, statistics, health) have no partial
form. A child that is already down when a query starts therefore takes its
whole relay out at admission, and coverage counts that relay as one missing
shard. A child that fails or times out during the search itself is left out
alone on `StreamSearch`, and on `SearchShard` unless its floor had counted
(see the unary vector route above).

Before any shard is searched the coordinator asks each for its vector
backend. That probe waits the shard timeout, so a relay child that accepts
connections but never answers holds the query for that long.

The coordinator sends no deadline with `SearchShard` or `StreamSearch`, so a
relay does not learn how long its parent will wait. A relay does honour a
`grpc-timeout` when a caller sets one, by failing its own scan when it runs
out. On `SearchShard` it also passes it to its children; on `StreamSearch`
it opens its child streams without one. It bounds each child by its own
shard timeout, so it leaves a hung child out only when that timeout is
shorter than its parent's. Otherwise the parent times the whole relay out
first. A relay reads its children's deliveries before it checks that
timeout, so a child that keeps sending can hold it past it.

A boost or signal stage that follows an answer a relay gave without one of
its children still asks that relay. The relay's statistics and rescore
routes have no partial form: while the child is down the boost fails the
query, and once it is back its statistics count although its rows are not
in the answer.

## Console

The search console shows a banner above the hits of a WARN answer with the
shard counts and one line per issue. A SUCCESS answer shows nothing.

## Evidence

- `tests/query_api/shard_loss.rs`: an unreachable shard on the dense,
  lexical and FP32 routes under each value of `allow_partial_results`,
  unary and streamed; zero shards answering; shard statistics; shards that
  score in different spaces; the dense receipt of an answer that went on
  without a shard; browse, boolean and decomposed hybrid counting every
  shard and failing without one; a membership read waiting no longer than
  the shard timeout.
- `tests/clustered_turbovec.rs`: the clustered backend and the shard
  fan-out report the same coverage.
- `tests/query_api/shard_faults.rs`: a shard lost in the BM25 scoring round
  with the statistics unchanged; a shard missing from both hybrid legs; a
  shard that hangs past the shard timeout; errors that fail the query
  whatever it accepts; a shard lost after its floor raised the shared one,
  with the rest asked again; boolean, decomposed hybrid and cascade failing
  at the statistics call their shard fails; a search call that breaks in
  transit counted as a shard that is away, and a version read, a scoring
  round, a boolean evaluation or a hybrid call that breaks in transit
  failing a strict query as `UNAVAILABLE`.
- `tests/query_api/late_loss.rs`: a lost shard's floor costing a second pass
  only when it could have cost a top row; a boost scoring the rows of the
  shards a query still has; a shard that fails a boost call failing the
  query; a vector search with no shard left failing as its shards did.
- `tests/query_api/clustered_loss.rs`: a shard that fails the hybrid call
  under the clustered backend is missing from both legs; a shard that is
  down or silent about its label range fails a clustered hybrid on the
  cascade and on `GLOBAL_RANK`, the silent one after one shard timeout; a
  lost shard fails a vector query.
- `tests/query_api/replica_failover.rs`: complete rows under
  `REPLICA_FAILOVER`, health WARN and CRITICAL and the return to OK, and the
  cursor rule; on a plain search and on a `Query`, a replica answering for
  a primary whose call breaks or that reports a fault of its own, and left
  unasked by a primary that refuses the request or runs out the timeout;
  health WARN for a shard whose timeout failed a query, unary and streamed.
- `tests/rerank_stage2/fallback.rs`: a reranker that refuses, hangs or has
  no text for a row.
- `tests/relay/child_loss.rs`: a child's issue forwarded through one and two
  relay levels; a child lost after its floor went up takes its relay out,
  and the root asks the other relay again; a child whose call breaks in
  transit counted as a child that is away, on both search routes.
- `tests/parents_colocated/fleet_verdict.rs`: an answer that went on without
  a shard claims no colocation, unary, streamed, through a relay, and with
  the shard lost before the stream opens.
- `src/relay/floors_seen.rs`: which child floors count against a relay.
- `src/coordinator/stream_run/kept_row_tests.rs`: a row that raised the
  floor is kept after its shard times out, a shard that keeps sending rows
  past the shard timeout has timed out, and a certificate delivered before
  the shard timeout counts, all under a paused clock.
- `src/coordinator/request_entry_tests.rs`,
  `tests/field_grants/streaming_boolean_and_revocation.rs` and
  `tests/field_grants/partial_answers.rs`: what a restricted caller reads,
  of a whole answer and of one a shard timed out of, and a boost under a
  document view going on without that shard.
