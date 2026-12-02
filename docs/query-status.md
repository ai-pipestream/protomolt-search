# Query status, coverage and issues

Every search and query response states how complete it is. A reader never
infers completeness from an empty error field, from the number of rows, or
from the end of a stream.

`SearchResponse`, `Bm25SearchResponse`, `HybridSearchResponse`,
`QueryResponse` and `QueryStreamCompletion` carry the same four fields,
defined in `proto/ai/protomolt/search/v1/query_status.proto`:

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
  finish, a replica answered in place of its primary, or the reranker did not
  run for some or all rows. `issues` names each cause.
- **FAILED.** There is no usable answer. A unary RPC reports a failed query as
  a gRPC error, so this value appears only on the terminal message of
  `QueryStream`, next to the error code and message and one issue that gives
  the reason.

A shard reports SUCCESS for its own scan only when every sealed segment and
the live tail ran to their own end. A walk that was stopped, cancelled or
ended by a timeout is never SUCCESS, whatever it had found.

## Reasons

| Reason | An answer may stand without it | Raised when |
| --- | --- | --- |
| `SHARD_TIMEOUT` | yes | A shard did not finish inside the shard timeout. |
| `SHARD_UNAVAILABLE` | yes | A shard could not be reached, or refused the call as unavailable. |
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
fails as a whole, whatever the request accepts. So does a query none of whose
planned shards answered: there is nothing to return.

Every shard error keeps its own gRPC code when it fails the query, so a
caller sees `UNAVAILABLE`, `DEADLINE_EXCEEDED` or `PERMISSION_DENIED` as the
shard gave it.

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

- The shard timeout bounds one shard's whole part of one fan-out, primary
  and hedge together. A shard it ends is `SHARD_TIMEOUT`.
- The query timeout bounds the whole request. A caller's shorter gRPC
  deadline replaces it. On `QueryStream` it runs from acceptance of the
  stream through the terminal message.
- The fan-outs stop a little before the request's budget ends, so the
  response can still be assembled: a tenth of the budget, at most 500 ms.

A shard that hangs therefore costs the smaller of the shard timeout and what
is left of the budget. With both at their defaults a hung shard uses almost
the whole budget, and the stages after the fan-out have only the reserve
left. An operator who wants a hung shard to end in a WARN answer rather than
a failed query sets the shard timeout well below the query timeout.

These are safety nets against a shard that never answers. They are not a way
to buy latency: a timed-out shard is always reported, never presented as a
complete answer.

The flags `--shard-deadline-ms`, `--stream-finish-settle-us`,
`--stream-finish-deadline-us` and `--stream-poll-delay-us` and their
configuration keys no longer exist. Neither the flag parser nor the
configuration file refuses a name it does not know, so a deployment that
still sets one of them starts without it taking effect.

## Rows kept from a shard that timed out

On the streaming vector route a shard sends rows as it finds them, and the
coordinator raises the shared floor from rows it has already received. When
such a shard then times out or fails, the rows it had sent stay in the
answer: floors derived from them have already pruned the other shards, so
dropping them would leave a hole no other shard can fill. The shard counts as
`shards_partial`, and its issue's `rows_retained` says how many of its rows
the response keeps.

Each streamed batch carries the document identity of its rows, read under
the snapshot the stream opened on, so a kept row can be presented without
asking its shard again. A later stage that would need the lost shard for a
kept row, a stored value or an FP32 rescore, cannot be served for that row.
The query then fails with `UNAVAILABLE` and names the row and the stage.

## Lexical and hybrid queries

- **BM25.** Scoring uses fleet-wide statistics gathered in a first round. A
  shard that fails in the scoring round is left out, and the statistics of
  the first round stay in force: the remaining rows score exactly as they
  would have in the complete answer. On the streamed BM25 route a pass that
  loses a shard is dropped and run again without it.
- **Hybrid.** One call per shard serves the vector leg and the BM25 leg
  together. A shard that fails it is missing from both legs, under
  `QUERY_STAGE_HYBRID`, so the fusion never sees one leg of a shard without
  the other.
- **Reranking.** The shortlist is reordered only once the reranker has
  answered. A reranker that times out or cannot be reached leaves every
  score and position of the stage before it as it was.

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
decomposed hybrid, the boolean fan-out, browse, aggregations and
percentiles, suggest, rescore, candidate fetch for reranking, lineage reads,
membership reads, the clustered vector backend, and variants.

An answer of browse, the boolean fan-out or decomposed hybrid counts every
shard it asked as complete, since it stands only when each of them answered.
The clustered vector backend is one index over the whole fleet, so its
answer counts every shard the request's filter did not rule out.

## What a restricted caller sees

`status`, the shard counts and `timed_out` of `coverage`, and the `reason`,
`stage` and `shard` of each issue are disclosed to every caller. An issue's
`target`, `detail` and `rows_retained`, and all of `shard_stats`, are
execution details: a caller under a document grant or field permissions
reads them as empty. See [query disclosure](query-disclosure.md).

## Health

`ClusterHealth` grades each target and the fleet as `HEALTH_STATUS_OK`,
`HEALTH_STATUS_WARN` or `HEALTH_STATUS_CRITICAL`.

- A target the probe cannot reach is CRITICAL.
- A target is WARN when it answers the probe, but a query on this
  coordinator timed out on its shard, found it unavailable or was served by
  its replica. The issue stands until the shard's primary has answered both a
  health probe and a query cleanly since. `standing_issue` gives the reason.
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
alone.

Before any shard is searched the coordinator asks each for its vector
backend. That probe waits the shard timeout, so a relay child that accepts
connections but never answers holds the query for that long.

## Console

The search console shows a banner above the hits of a WARN answer with the
shard counts and one line per issue. A SUCCESS answer shows nothing.

## Evidence

- `tests/query_api/shard_loss.rs`: an unreachable shard on the dense,
  lexical and FP32 routes under each value of `allow_partial_results`,
  unary and streamed; zero shards answering; shard statistics; shards that
  score in different spaces; the dense receipt of an answer that went on
  without a shard; browse, boolean and decomposed hybrid counting every
  shard and failing without one.
- `tests/clustered_turbovec.rs`: the clustered backend and the shard
  fan-out report the same coverage.
- `tests/query_api/shard_faults.rs`: a shard lost in the BM25 scoring round
  with the statistics unchanged; a shard missing from both hybrid legs; a
  shard that hangs past the shard timeout; errors that fail the query
  whatever it accepts.
- `tests/query_api/replica_failover.rs`: complete rows under
  `REPLICA_FAILOVER`, health WARN and CRITICAL and the return to OK, and the
  cursor rule.
- `tests/rerank_stage2/fallback.rs`: a reranker that refuses, hangs or has
  no text for a row.
- `tests/relay/child_loss.rs`: a child's issue forwarded through one and two
  relay levels.
- `src/coordinator/stream_run/kept_row_tests.rs`: a row that raised the
  floor is kept after its shard times out, under a paused clock.
- `src/coordinator/request_entry_tests.rs` and
  `tests/field_grants/streaming_boolean_and_revocation.rs`: what a
  restricted caller reads.
